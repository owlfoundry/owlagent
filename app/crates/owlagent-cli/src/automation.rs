use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use clap::Subcommand;
use owlagent_client::Client;
use owlagent_protocol::automation::{DictationRequest, ScheduleListQuery};
use serde::de::DeserializeOwned;
use std::{
    io::Read as _,
    path::{Path, PathBuf},
};

use crate::print_json;

#[derive(Subcommand)]
pub enum Schedule {
    List {
        #[arg(long)]
        limit: Option<u32>,
        #[arg(long)]
        cursor: Option<String>,
    },
    Get {
        id: String,
    },
    /// Read a `ScheduleInput` JSON document.
    Create {
        json: PathBuf,
    },
    /// Read a version-fenced `ScheduleUpdate` JSON document.
    Update {
        id: String,
        json: PathBuf,
    },
    Delete {
        id: String,
    },
    /// Read a `SchedulePreview` JSON document.
    Preview {
        json: PathBuf,
    },
    RunNow {
        id: String,
    },
    Occurrences {
        id: String,
        #[arg(long)]
        limit: Option<u32>,
        #[arg(long)]
        cursor: Option<String>,
    },
    Occurrence {
        id: String,
        occurrence: String,
    },
    Read {
        id: String,
        occurrence: String,
    },
}

#[derive(Subcommand)]
pub enum Bot {
    Status,
    Messages {
        #[arg(long)]
        before: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
    },
    Send {
        message: String,
    },
    Pause,
    Resume,
    Heartbeat,
    Read,
    Notes,
    GetNote {
        id: String,
    },
    WriteNote {
        id: String,
        text: String,
    },
    ClearNote {
        id: String,
    },
}

fn bounded_file(path: &Path, bytes: u64) -> Result<Vec<u8>> {
    let mut result = vec![];
    std::fs::File::open(path)
        .with_context(|| format!("open {}", path.display()))?
        .take(bytes + 1)
        .read_to_end(&mut result)?;
    ensure!(result.len() as u64 <= bytes, "input exceeds {bytes} bytes");
    Ok(result)
}

fn json_file<T: DeserializeOwned>(path: &Path) -> Result<T> {
    serde_json::from_slice(&bounded_file(path, 4 * 1024 * 1024)?)
        .with_context(|| format!("decode {}", path.display()))
}

pub async fn schedule(client: &Client, command: Schedule) -> Result<()> {
    match command {
        Schedule::List { limit, cursor } => print_json(
            &client
                .schedules(&ScheduleListQuery { limit, cursor })
                .await?,
        ),
        Schedule::Get { id } => print_json(&client.schedule(&id).await?),
        Schedule::Create { json } => print_json(&client.create_schedule(&json_file(&json)?).await?),
        Schedule::Update { id, json } => {
            print_json(&client.update_schedule(&id, &json_file(&json)?).await?)
        }
        Schedule::Delete { id } => client.delete_schedule(&id).await,
        Schedule::Preview { json } => {
            print_json(&client.preview_schedule(&json_file(&json)?).await?)
        }
        Schedule::RunNow { id } => print_json(&client.run_schedule_now(&id).await?),
        Schedule::Occurrences { id, limit, cursor } => print_json(
            &client
                .schedule_occurrences(
                    &id,
                    &owlagent_protocol::automation::ScheduleRunQuery { limit, cursor },
                )
                .await?,
        ),
        Schedule::Occurrence { id, occurrence } => {
            print_json(&client.schedule_occurrence(&id, &occurrence).await?)
        }
        Schedule::Read { id, occurrence } => {
            client.mark_schedule_occurrence_read(&id, &occurrence).await
        }
    }
}

pub async fn bot(client: &Client, command: Bot) -> Result<()> {
    match command {
        Bot::Status => print_json(&client.bot_status().await?),
        Bot::Messages { before, limit } => {
            print_json(&client.bot_messages(before.as_deref(), limit).await?)
        }
        Bot::Send { message } => print_json(&client.send_bot_message(message).await?),
        Bot::Pause => client.set_bot_paused(true).await,
        Bot::Resume => client.set_bot_paused(false).await,
        Bot::Heartbeat => client.trigger_bot_heartbeat().await,
        Bot::Read => client.mark_bot_read().await,
        Bot::Notes => print_json(&client.bot_notes().await?),
        Bot::GetNote { id } => print_json(&client.bot_note(&id).await?),
        Bot::WriteNote { id, text } => client.write_bot_note(&id, text).await,
        Bot::ClearNote { id } => client.clear_bot_note(&id).await,
    }
}

pub async fn dictation(
    client: &Client,
    wav: &Path,
    thread: Option<String>,
    project: Option<String>,
    locale: Option<String>,
) -> Result<()> {
    let input = DictationRequest {
        wav_base64: STANDARD.encode(bounded_file(wav, 10 * 1024 * 1024 + 44)?),
        thread_id: thread,
        project_id: project,
        locale,
        reference: owlagent_protocol::automation::DictationReference::default(),
    };
    print_json(&client.dictation(&input).await?)
}

pub async fn rpc(client: &Client, path: &Path, version: &str) -> Result<()> {
    if let Some(response) = client.automation_rpc(version, &json_file(path)?).await? {
        print_json(&response)?;
    }
    Ok(())
}
