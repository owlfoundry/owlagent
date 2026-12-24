use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json};

use super::{Command, Config, executable};
use crate::environment::{
    EnvironmentError as Error, FileEntry, FileKind, FileOperation, FileRequest, FileResponse,
    Result, SearchHit,
};

const SCRIPT: &str = include_str!("files.py");
const MAX_IO: usize = 1024 * 1024;
const MAX_METADATA: usize = 256 * 1024;
const MAX_PAGE: usize = 256;
const MAX_ENTRIES: usize = 10_000;

#[derive(Clone, Copy)]
pub(super) enum Shape {
    Stat,
    Bytes { offset: u64, limit: usize },
    Entries(usize),
    Matches { limit: usize, line_bytes: usize },
    Written,
    Changed,
}

impl Shape {
    fn effectful(self) -> bool {
        matches!(self, Self::Written | Self::Changed)
    }
}

pub(super) struct Call {
    pub command: Command,
    pub response: Shape,
}

impl Call {
    pub fn new(config: &Config, request: &FileRequest) -> Result<Self> {
        let path = config.path(&request.path)?;
        let excluded = request
            .excluded
            .iter()
            .map(|p| config.path(p).map(|p| p.to_string()))
            .collect::<Result<Vec<_>>>()?;
        let mut input = &[][..];
        let replacement;
        let (parameters, response) = match &request.operation {
            FileOperation::Stat => (json!({"op":"stat"}), Shape::Stat),
            FileOperation::Read { offset, limit } | FileOperation::Stream { offset, limit } => {
                if *limit == 0 || *limit > MAX_IO {
                    return Err(Error::Limit);
                }
                (
                    json!({"op":"read","offset":offset,"limit":limit}),
                    Shape::Bytes {
                        offset: *offset,
                        limit: *limit,
                    },
                )
            }
            FileOperation::List {
                recursive,
                offset,
                limit,
            } => {
                page(*offset, MAX_ENTRIES, *limit)?;
                (
                    json!({"op":"list","recursive":recursive,"offset":offset,"limit":limit}),
                    Shape::Entries(*limit),
                )
            }
            FileOperation::Search {
                literal,
                regex,
                offset,
                limit,
                line_bytes,
            } => {
                if *regex {
                    return Err(Error::Unsupported);
                }
                page(*offset, MAX_IO, *limit)?;
                if literal.is_empty()
                    || literal.len() > MAX_IO
                    || *line_bytes == 0
                    || *line_bytes > MAX_IO
                {
                    return Err(Error::Limit);
                }
                input = literal.as_bytes();
                (
                    json!({"op":"search","offset":offset,"limit":limit,"line_bytes":line_bytes}),
                    Shape::Matches {
                        limit: *limit,
                        line_bytes: *line_bytes,
                    },
                )
            }
            FileOperation::Write { bytes, overwrite } => {
                input = bytes;
                (json!({"op":"write","overwrite":overwrite}), Shape::Written)
            }
            FileOperation::Patch { old, new } => {
                if old.is_empty() {
                    return Err(Error::Conflict);
                }
                if old.len().saturating_add(new.len()) > MAX_IO {
                    return Err(Error::Limit);
                }
                replacement = [old.as_bytes(), new.as_bytes()].concat();
                input = &replacement;
                (json!({"op":"patch","old_length":old.len()}), Shape::Written)
            }
            FileOperation::Move {
                destination,
                recursive,
            } => {
                let destination = config.path(destination)?.to_string();
                (
                    json!({"op":"move","destination":destination,"recursive":recursive}),
                    Shape::Changed,
                )
            }
            FileOperation::Remove { recursive } => {
                (json!({"op":"remove","recursive":recursive}), Shape::Changed)
            }
        };
        let command = command(
            config,
            &json!({
                "root": config.descriptor.root, "path":path.to_string(), "excluded":excluded, "args":parameters,
            }),
            input,
        )?;
        Ok(Self { command, response })
    }

    pub fn effectful(&self) -> bool {
        self.response.effectful()
    }
}

fn page(offset: usize, max_offset: usize, limit: usize) -> Result<()> {
    if limit == 0 || limit > MAX_PAGE || offset > max_offset {
        return Err(Error::Limit);
    }
    Ok(())
}

fn command(config: &Config, args: &Value, input: &[u8]) -> Result<Command> {
    let helper = config.file_helper.as_deref().ok_or(Error::Unsupported)?;
    let metadata = serde_json::to_vec(args).map_err(|_| Error::Io)?;
    if metadata.len() > MAX_METADATA || input.len() > MAX_IO {
        return Err(Error::Limit);
    }
    let metadata_len = u32::try_from(metadata.len()).map_err(|_| Error::Limit)?;
    let input_len = u32::try_from(input.len()).map_err(|_| Error::Limit)?;
    let mut stdin = Vec::with_capacity(8 + metadata.len() + input.len());
    stdin.extend_from_slice(&metadata_len.to_be_bytes());
    stdin.extend_from_slice(&input_len.to_be_bytes());
    stdin.extend_from_slice(&metadata);
    stdin.extend_from_slice(input);
    Ok(Command {
        executable: executable(helper),
        argv: ["-I", "-S", "-B", "-c", SCRIPT].map(str::to_owned).into(),
        cwd: config.descriptor.cwd.clone(),
        stdin: Some(stdin),
    })
}

pub(super) fn probe(config: &Config) -> Result<(Command, Vec<u8>)> {
    let command = command(
        config,
        &json!({
            "root": config.descriptor.root, "path":config.descriptor.cwd, "excluded":[],
            "args":{"op":"probe", "shell":config.shell.as_ref().map(|shell| executable(&shell.executable))},
        }),
        &[],
    )?;
    Ok((command, b"\0\0\0\x0e{\"ready\":true}".to_vec()))
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Reply {
    Error { code: Code },
    Stat { entry: Entry },
    Bytes { data: String, has_more: bool },
    Entries { entries: Vec<Entry>, has_more: bool },
    Matches { matches: Vec<Hit>, has_more: bool },
    Changed { bytes_written: Option<u64> },
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Code {
    InvalidPath,
    InvalidOffset,
    Unrepresentable,
    Denied,
    Unsupported,
    NotFound,
    Conflict,
    Limit,
    Io,
    PartialWrite,
    PartialRemoval,
}

#[derive(Deserialize)]
struct Entry {
    path: String,
    kind: FileKind,
    size: u64,
}

impl From<Entry> for FileEntry {
    fn from(entry: Entry) -> Self {
        Self {
            path: entry.path,
            size: entry.size,
            kind: entry.kind,
        }
    }
}

#[derive(Deserialize)]
struct Hit {
    path: String,
    line: u64,
    text: String,
    truncated: bool,
}

pub(super) fn response(shape: Shape, bytes: &[u8]) -> Option<Result<FileResponse>> {
    let (header, body) = bytes.split_first_chunk::<4>()?;
    if u32::from_be_bytes(*header) as usize != body.len() {
        return None;
    }
    let reply = serde_json::from_slice(body).ok()?;
    Some(Ok(match (shape, reply) {
        (_, Reply::Error { code }) => {
            return Some(Err(match code {
                Code::InvalidPath => Error::InvalidPath,
                Code::InvalidOffset => Error::InvalidOffset,
                Code::Unrepresentable => Error::Unrepresentable,
                Code::Denied => Error::Denied,
                Code::Unsupported => Error::Unsupported,
                Code::NotFound => Error::NotFound,
                Code::Conflict => Error::Conflict,
                Code::Limit => Error::Limit,
                Code::Io => super::uncertain(shape.effectful()),
                Code::PartialWrite if matches!(shape, Shape::Written) => Error::PartialWrite,
                Code::PartialRemoval if matches!(shape, Shape::Changed) => Error::PartialRemoval,
                _ => return None,
            }));
        }
        (Shape::Stat, Reply::Stat { entry }) => FileResponse::Stat(entry.into()),
        (Shape::Bytes { offset, limit }, Reply::Bytes { data, has_more }) => {
            let data = STANDARD.decode(data).ok()?;
            if data.len() > limit || (has_more && data.len() != limit) {
                return None;
            }
            FileResponse::Bytes {
                next_offset: offset.checked_add(data.len() as u64)?,
                data: data.into(),
                has_more,
            }
        }
        (Shape::Entries(limit), Reply::Entries { entries, has_more }) if entries.len() <= limit => {
            FileResponse::Entries {
                entries: entries.into_iter().map(Into::into).collect(),
                has_more,
            }
        }
        (Shape::Matches { limit, line_bytes }, Reply::Matches { matches, has_more })
            if matches.len() <= limit
                && matches
                    .iter()
                    .all(|item| item.line > 0 && item.text.len() <= line_bytes) =>
        {
            FileResponse::Matches {
                matches: matches
                    .into_iter()
                    .map(|item| SearchHit {
                        path: item.path,
                        line: item.line,
                        text: item.text,
                        truncated: item.truncated,
                    })
                    .collect(),
                has_more,
            }
        }
        (
            Shape::Written,
            Reply::Changed {
                bytes_written: Some(n),
            },
        ) if n <= MAX_IO as u64 => FileResponse::Changed {
            bytes_written: Some(n),
        },
        (
            Shape::Changed,
            Reply::Changed {
                bytes_written: None,
            },
        ) => FileResponse::Changed {
            bytes_written: None,
        },
        _ => return None,
    }))
}
