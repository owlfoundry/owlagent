use super::{Error, Rpc};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_client::Client;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const MIB: usize = 1024 * 1024;

pub(super) enum Part {
    Text(String),
    Blob {
        mime: String,
        name: Option<String>,
        data: Vec<u8>,
    },
}

fn required<'a>(value: &'a Value, key: &str) -> Rpc<&'a str> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::invalid("Missing content block field"))
}

fn blob(encoded: &str, mime: &str, image: bool, name: Option<String>) -> Rpc<Part> {
    let token = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".+-_".contains(&b))
    };
    if !mime
        .split_once('/')
        .is_some_and(|(kind, subtype)| token(kind) && token(subtype) && (!image || kind == "image"))
    {
        return Err(Error::invalid("Invalid attachment MIME type"));
    }
    if encoded.len() > (10 * MIB).div_ceil(3) * 4 {
        return Err(Error::invalid("Attachment exceeds 10 MiB"));
    }
    let data = STANDARD
        .decode(encoded)
        .map_err(|_| Error::invalid("Invalid attachment Base64"))?;
    if data.is_empty() || data.len() > 10 * MIB {
        return Err(Error::invalid("Invalid attachment size"));
    }
    Ok(Part::Blob {
        mime: mime.to_ascii_lowercase(),
        name,
        data,
    })
}

pub(super) fn decode(prompt: &Value) -> Rpc<Vec<Part>> {
    let blocks = prompt
        .as_array()
        .filter(|parts| (1..=64).contains(&parts.len()))
        .ok_or_else(|| Error::invalid("Expected 1–64 prompt blocks"))?;
    let mut attachments = 0;
    let mut binary_bytes = 0;
    blocks
        .iter()
        .map(|block| {
            let part = match block["type"].as_str() {
                Some("text") => Part::Text(required(block, "text")?.to_owned()),
                Some("resource_link") => {
                    let uri = required(block, "uri")?;
                    let name = block["title"]
                        .as_str()
                        .or_else(|| block["name"].as_str())
                        .unwrap_or(uri);
                    let description = block["description"].as_str().unwrap_or_default();
                    Part::Text(format!("{name} ({uri})\n{description}"))
                }
                Some("resource") => {
                    let resource = &block["resource"];
                    let uri = required(resource, "uri")?;
                    let name = uri
                        .split(['?', '#'])
                        .next()
                        .and_then(|uri| uri.rsplit('/').next())
                        .filter(|name| !name.is_empty())
                        .map(str::to_owned);
                    match (resource["text"].as_str(), resource["blob"].as_str()) {
                        (Some(text), None) => Part::Text(format!("{uri}\n{text}")),
                        (None, Some(data)) => blob(
                            data,
                            resource["mimeType"]
                                .as_str()
                                .unwrap_or("application/octet-stream"),
                            false,
                            name,
                        )?,
                        _ => {
                            return Err(Error::invalid(
                                "Expected an embedded text or blob resource",
                            ));
                        }
                    }
                }
                Some("image") => blob(
                    required(block, "data")?,
                    required(block, "mimeType")?,
                    true,
                    None,
                )?,
                _ => return Err(Error::invalid("Unsupported prompt block type")),
            };
            if let Part::Blob { data, .. } = &part {
                attachments += 1;
                binary_bytes += data.len();
                if attachments > 8 || binary_bytes > 20 * MIB {
                    return Err(Error::invalid("Maximum eight attachments and 20 MiB total"));
                }
            }
            Ok(part)
        })
        .collect()
}

pub(super) async fn upload(
    client: &Client,
    thread: &str,
    parts: Vec<Part>,
    cancel: &CancellationToken,
) -> Rpc<Vec<Value>> {
    let mut input = Vec::with_capacity(parts.len());
    for part in parts {
        if cancel.is_cancelled() {
            break;
        }
        input.push(match part {
            Part::Text(text) => json!(text),
            Part::Blob { mime, name, data } => {
                let attachment = client.upload_attachment(thread, data).await?;
                json!({"attachment_id": attachment.attachment_id, "media_type":mime, "name":name})
            }
        });
    }
    Ok(input)
}
