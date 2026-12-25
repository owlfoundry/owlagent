//! Mem0 Platform and self-hosted OSS adapters. Single-ID mutations are withheld because
//! neither default endpoint atomically enforces the bound namespace.

use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error as _,
    io,
    sync::Arc,
    time::Duration,
};

use owlagent_core::{AddressDenied, PrivateNetworkAccess};
use reqwest::{
    Client, Method, RequestBuilder, Url,
    dns::{Addrs, Name, Resolve, Resolving},
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::{
    MemoryEgress,
    record::{
        MAX_RECORD_PAGE_LIMIT, MAX_RECORD_SEARCH_LIMIT, MemoryRecord, RecordMemoryStore,
        RecordPage, RecordSupport, validate_record_text,
    },
};
use crate::{StoreError, StoreFuture};

struct Mem0Resolver(PrivateNetworkAccess);

impl Resolve for Mem0Resolver {
    fn resolve(&self, name: Name) -> Resolving {
        let access = self.0;
        Box::pin(async move {
            let answers: Vec<_> = tokio::net::lookup_host((name.as_str(), 0)).await?.collect();
            if answers.is_empty() {
                return Err(io::Error::new(io::ErrorKind::NotFound, "empty DNS result").into());
            }
            access.check_resolved(&answers)?;
            Ok(Box::new(answers.into_iter()) as Addrs)
        })
    }
}

const RESPONSE_BYTES: usize = 8 * 1024 * 1024;
const OSS_LIMIT: usize = 1000;
const PLATFORM_FIELDS: [&str; 3] = ["id", "memory", "user_id"];
const PLATFORM_LIST: &str = "/v3/memories/";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mem0Backend {
    Platform,
    Oss,
}

pub struct Mem0RecordStore {
    client: Client,
    base: Url,
    backend: Mem0Backend,
    user_id: String,
    secret: HeaderValue,
    // Bind a cursor to this endpoint, namespace, and credential binding without exposing credentials.
    cursor_scope: String,
}

impl Mem0RecordStore {
    /// Bind a backend origin, credential and user namespace. The client never follows redirects.
    ///
    /// # Errors
    /// Returns `InvalidRef` for invalid binding fields or `Io` if the client cannot initialize.
    pub fn new(
        backend: Mem0Backend,
        base_url: &str,
        user_id: impl Into<String>,
        credential: &str,
    ) -> Result<Self, StoreError> {
        Self::new_with_access(
            backend,
            base_url,
            user_id,
            credential,
            PrivateNetworkAccess::Deny,
        )
    }

    /// Bind one record-memory backend with an explicit direct network ceiling.
    ///
    /// # Errors
    /// Rejects invalid binding fields, denied addresses, and client initialization failures.
    pub fn new_with_access(
        backend: Mem0Backend,
        base_url: &str,
        user_id: impl Into<String>,
        credential: &str,
        access: PrivateNetworkAccess,
    ) -> Result<Self, StoreError> {
        let base = Url::parse(base_url).map_err(|_| StoreError::InvalidRef)?;
        let user_id = user_id.into();
        if !matches!(base.scheme(), "http" | "https")
            || base.host().is_none()
            || !base.username().is_empty()
            || base.password().is_some()
            || base.path() != "/"
            || base.query().is_some()
            || base.fragment().is_some()
            || !(1..=256).contains(&user_id.chars().count())
            || user_id.chars().any(|ch| {
                ch.is_whitespace()
                    || ch == '*'
                    || (ch.escape_debug().count() != 1 && !matches!(ch, '\\' | '\'' | '"'))
            })
            || credential.is_empty()
        {
            return Err(StoreError::InvalidRef);
        }
        if let Some(ip) = base
            .host_str()
            .and_then(|host| host.trim_matches(['[', ']']).parse().ok())
        {
            access.check(ip).map_err(|_| StoreError::Denied)?;
        }
        let mut secret = match backend {
            Mem0Backend::Platform => HeaderValue::from_str(&format!("Token {credential}")),
            Mem0Backend::Oss => HeaderValue::from_str(credential),
        }
        .map_err(|_| StoreError::InvalidRef)?;
        secret.set_sensitive(true);
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .no_proxy()
            .dns_resolver(Arc::new(Mem0Resolver(access)))
            .timeout(Duration::from_secs(15))
            .build()
            .map_err(|_| StoreError::Io)?;
        Ok(Self {
            client,
            base,
            backend,
            user_id,
            secret,
            cursor_scope: uuid::Uuid::new_v4().simple().to_string(),
        })
    }

    fn request(&self, method: Method, url: Url) -> RequestBuilder {
        let header = match self.backend {
            Mem0Backend::Platform => AUTHORIZATION,
            Mem0Backend::Oss => reqwest::header::HeaderName::from_static("x-api-key"),
        };
        self.client
            .request(method, url)
            .header(header, self.secret.clone())
    }

    fn url(&self, path: &str) -> Url {
        let mut url = self.base.clone();
        url.set_path(path);
        url
    }

    fn filters(&self) -> Value {
        json!({"user_id": self.user_id})
    }

    fn post(&self, url: Url, body: &Value) -> RequestBuilder {
        self.request(Method::POST, url)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string())
    }

    async fn response<T: DeserializeOwned>(
        &self,
        req: RequestBuilder,
        write: bool,
    ) -> Result<T, StoreError> {
        let uncertain = if write {
            StoreError::OutcomeUnknown
        } else {
            StoreError::Io
        };
        let invalid = if write {
            StoreError::OutcomeUnknown
        } else {
            StoreError::Integrity
        };
        let request = req.build().map_err(|_| StoreError::InvalidRef)?;
        let mut response = self.client.execute(request).await.map_err(|error| {
            if std::iter::successors(error.source(), |source| (*source).source())
                .any(<dyn std::error::Error>::is::<AddressDenied>)
            {
                StoreError::Denied
            } else {
                uncertain
            }
        })?;
        let status = response.status();
        if !status.is_success() {
            return Err(
                if status.is_server_error() || status.is_redirection() || status.as_u16() == 408 {
                    uncertain
                } else if matches!(status.as_u16(), 401 | 403) {
                    StoreError::Denied
                } else {
                    StoreError::Unavailable
                },
            );
        }
        if response
            .content_length()
            .is_some_and(|len| len > RESPONSE_BYTES as u64)
        {
            return Err(invalid);
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| uncertain)? {
            if chunk.len() > RESPONSE_BYTES - body.len() {
                return Err(invalid);
            }
            body.extend_from_slice(&chunk);
        }
        serde_json::from_slice(&body).map_err(|_| invalid)
    }

    fn scoped(&self, raw: Vec<WireRecord>, limit: usize) -> Result<Vec<MemoryRecord>, StoreError> {
        if raw.len() > limit {
            return Err(StoreError::Integrity);
        }
        let mut seen = BTreeSet::new();
        for record in &raw {
            if record.user_id != self.user_id
                || !valid_id(&record.id)
                || !seen.insert(&record.id)
                || validate_record_text(&record.memory).is_err()
            {
                return Err(StoreError::Integrity);
            }
        }
        Ok(raw
            .into_iter()
            .map(|record| MemoryRecord {
                id: record.id,
                text: record.memory,
            })
            .collect())
    }

    async fn oss_records(&self) -> Result<Vec<MemoryRecord>, StoreError> {
        let mut url = self.url("/memories");
        url.query_pairs_mut()
            .append_pair("user_id", &self.user_id)
            .append_pair("top_k", "1000");
        let records: Results = self.response(self.request(Method::GET, url), false).await?;
        self.scoped(records.complete_records()?, OSS_LIMIT)
    }

    async fn platform_list(
        &self,
        page: usize,
        limit: usize,
    ) -> Result<(Vec<MemoryRecord>, bool), StoreError> {
        let mut url = self.url(PLATFORM_LIST);
        url.query_pairs_mut()
            .append_pair("page", &page.to_string())
            .append_pair("page_size", &limit.to_string());
        let data: PlatformPage = self
            .response(
                self.post(
                    url.clone(),
                    &json!({"filters": self.filters(), "fields": PLATFORM_FIELDS}),
                ),
                false,
            )
            .await?;
        let records = self.scoped(data.results, limit)?;
        let offset = (page - 1)
            .checked_mul(limit)
            .ok_or(StoreError::InvalidRef)?;
        let remaining = data.count.saturating_sub(offset);
        if records.len() != remaining.min(limit) || (remaining > limit) != data.next.is_some() {
            return Err(StoreError::Integrity);
        }
        if let Some(next) = &data.next {
            let next = url.join(next).map_err(|_| StoreError::Integrity)?;
            let pairs: Vec<_> = next.query_pairs().collect();
            let query: BTreeMap<_, _> = pairs
                .iter()
                .map(|(k, v)| (k.as_ref(), v.as_ref()))
                .collect();
            let next_page = page
                .checked_add(1)
                .ok_or(StoreError::Integrity)?
                .to_string();
            if next.origin() != url.origin()
                || next.path() != PLATFORM_LIST
                || !next.username().is_empty()
                || next.password().is_some()
                || next.fragment().is_some()
                || pairs.len() != 2
                || query.get("page") != Some(&next_page.as_str())
                || query.get("page_size") != Some(&limit.to_string().as_str())
            {
                return Err(StoreError::Integrity);
            }
        }
        Ok((records, data.next.is_some()))
    }

    async fn readback(&self, id: &str, text: &str) -> Result<MemoryRecord, StoreError> {
        let mut url = match self.backend {
            Mem0Backend::Platform => self.url("/v1/memories/"),
            Mem0Backend::Oss => {
                let records = self.oss_records().await?;
                if records.len() == OSS_LIMIT
                    || !records
                        .iter()
                        .any(|record| record.id == id && record.text == text)
                {
                    return Err(StoreError::Integrity);
                }
                self.url("/memories")
            }
        };
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|()| StoreError::InvalidRef)?;
            segments.pop_if_empty().push(id);
            if self.backend == Mem0Backend::Platform {
                segments.push("");
            }
        }
        let raw = self.response(self.request(Method::GET, url), false).await?;
        self.scoped(vec![raw], 1)?
            .into_iter()
            .find(|record| record.id == id && record.text == text)
            .ok_or(StoreError::Integrity)
    }
}

fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn page_digest(records: &[MemoryRecord]) -> String {
    let mut digest = Sha256::new();
    let mut ids = records
        .iter()
        .map(|record| record.id.as_str())
        .collect::<Vec<_>>();
    ids.sort_unstable();
    for id in ids {
        digest.update(id.as_bytes());
        digest.update([0]);
    }
    hex::encode(digest.finalize())
}

#[derive(Deserialize)]
struct WireRecord {
    id: String,
    user_id: String,
    memory: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Results {
    Envelope {
        results: Vec<WireRecord>,
        count: Option<usize>,
        next: Option<String>,
    },
    Array(Vec<WireRecord>),
}
impl Results {
    fn records(self) -> Vec<WireRecord> {
        match self {
            Self::Envelope { results, .. } | Self::Array(results) => results,
        }
    }

    fn complete_records(self) -> Result<Vec<WireRecord>, StoreError> {
        if let Self::Envelope {
            results,
            count,
            next,
        } = &self
            && (count.is_some_and(|count| count != results.len())
                || next.as_ref().is_some_and(|next| !next.is_empty()))
        {
            return Err(StoreError::Integrity);
        }
        Ok(self.records())
    }
}

#[derive(Deserialize)]
struct PlatformPage {
    count: usize,
    next: Option<String>,
    results: Vec<WireRecord>,
}

impl RecordMemoryStore for Mem0RecordStore {
    fn egress(&self) -> MemoryEgress {
        MemoryEgress::RemoteHost(self.base.host_str().expect("validated host").into())
    }

    fn support(&self) -> RecordSupport {
        RecordSupport {
            update: false,
            delete: false,
        }
    }

    fn search<'a>(&'a self, query: &'a str, limit: usize) -> StoreFuture<'a, Vec<MemoryRecord>> {
        Box::pin(async move {
            if !(1..=MAX_RECORD_SEARCH_LIMIT).contains(&limit) || query.trim().is_empty() {
                return Err(StoreError::InvalidLimit);
            }
            let path = match self.backend {
                Mem0Backend::Platform => "/v3/memories/search/",
                Mem0Backend::Oss => "/search",
            };
            let mut body = json!({"query": query, "filters": self.filters(), "top_k": limit});
            if self.backend == Mem0Backend::Platform {
                body["fields"] = json!(PLATFORM_FIELDS);
            }
            let req = self.post(self.url(path), &body);
            let data: Results = self.response(req, false).await?;
            self.scoped(data.records(), limit)
        })
    }

    fn list<'a>(&'a self, cursor: Option<&'a str>, limit: usize) -> StoreFuture<'a, RecordPage> {
        Box::pin(async move {
            if !(1..=MAX_RECORD_PAGE_LIMIT).contains(&limit) {
                return Err(StoreError::InvalidLimit);
            }
            let mut cursor = cursor.map(|cursor| cursor.split(':'));
            let (position, previous) = if let Some(parts) = &mut cursor {
                let scope = parts.next();
                let size = parts.next().and_then(|s| s.parse::<usize>().ok());
                let position = parts
                    .next()
                    .and_then(|s| s.parse::<usize>().ok())
                    .ok_or(StoreError::InvalidRef)?;
                let previous = parts.next().ok_or(StoreError::InvalidRef)?;
                let valid = match self.backend {
                    Mem0Backend::Platform => {
                        previous.len() == 64
                            && previous
                                .bytes()
                                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                    }
                    Mem0Backend::Oss => position == 1 && valid_id(previous),
                };
                if scope != Some(self.cursor_scope.as_str())
                    || size != Some(limit)
                    || position == 0
                    || !valid
                    || parts.next().is_some()
                {
                    return Err(StoreError::InvalidRef);
                }
                (position, Some(previous))
            } else {
                (0, None)
            };
            let (records, next) = match self.backend {
                Mem0Backend::Platform => {
                    let page = position.checked_add(1).ok_or(StoreError::InvalidRef)?;
                    let (records, more) = self.platform_list(page, limit).await?;
                    let digest = page_digest(&records);
                    if previous == Some(digest.as_str()) || (position > 0 && records.is_empty()) {
                        return Err(StoreError::Integrity);
                    }
                    let next =
                        more.then(|| format!("{}:{limit}:{page}:{digest}", self.cursor_scope));
                    (records, next)
                }
                Mem0Backend::Oss => {
                    let mut records = self.oss_records().await?;
                    records.sort_unstable_by(|a, b| a.id.cmp(&b.id));
                    let start = previous.map_or(0, |id| {
                        records.partition_point(|record| record.id.as_str() <= id)
                    });
                    let mut iter = records.into_iter().skip(start);
                    let records: Vec<_> = iter.by_ref().take(limit).collect();
                    let next = if iter.next().is_some() {
                        records
                            .last()
                            .map(|record| format!("{}:{limit}:1:{}", self.cursor_scope, record.id))
                    } else {
                        None
                    };
                    (records, next)
                }
            };
            Ok(RecordPage { records, next })
        })
    }

    fn add<'a>(&'a self, text: &'a str) -> StoreFuture<'a, MemoryRecord> {
        Box::pin(async move {
            validate_record_text(text)?;
            let path = match self.backend {
                Mem0Backend::Platform => "/v3/memories/add/",
                Mem0Backend::Oss => "/memories",
            };
            let req = self.post(self.url(path), &json!({"messages": [{"role": "user", "content": text}], "user_id": self.user_id, "infer": false}));
            let data: Value = self.response(req, true).await?;
            if data.get("event_id").is_some()
                || data
                    .get("status")
                    .and_then(Value::as_str)
                    .is_some_and(|status| status.eq_ignore_ascii_case("pending"))
            {
                return Err(StoreError::OutcomeUnknown);
            }
            let results = data
                .as_array()
                .or_else(|| data.get("results").and_then(Value::as_array));
            let id = results
                .filter(|results| results.len() == 1)
                .and_then(|results| results[0].get("id"))
                .and_then(Value::as_str)
                .filter(|id| valid_id(id))
                .ok_or(StoreError::OutcomeUnknown)?;
            self.readback(id, text)
                .await
                .map_err(|_| StoreError::OutcomeUnknown)
        })
    }
}
