use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::Value;

use crate::common::wire::HttpRequest;

pub type Result<T> = std::result::Result<T, String>;
pub type Headers = Vec<(String, String)>;
pub const KEY: &str = "owl-cassette-fixture-key";
pub const REQUEST_HEADERS: &[&str] = &[
    "accept",
    "anthropic-beta",
    "anthropic-version",
    "api-key",
    "authorization",
    "content-type",
    "openai-beta",
    "sec-websocket-protocol",
    "x-api-key",
    "x-goog-api-key",
    "x-session-id",
    "x-vertex-ai-llm-shared-request-type",
];

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Cassette {
    pub version: u8,
    pub source: Source,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub derived_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fault_note: Option<String>,
    pub interactions: Vec<Interaction>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Recorded,
    Synthetic,
    Derived,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Interaction {
    pub request: Request,
    pub response: Response,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub method: String,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub headers: Headers,
    pub body: Value,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub status: u16,
    pub headers: Headers,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<Http>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws: Option<Vec<Step>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Http {
    pub body: String,
    pub cuts: Vec<usize>,
    pub end: End,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum End {
    Eof,
    Loss,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub dir: Direction,
    pub opcode: Opcode,
    pub payload: Value,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Client,
    Server,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Opcode {
    Text,
    Close,
    Loss,
}

impl Cassette {
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(bytes).map_err(|_| "invalid cassette UTF-8")?;
        let value: Self =
            serde_json::from_value(parse_json(text)?).map_err(|_| "invalid cassette schema")?;
        value.validate()?;
        Ok(value)
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != 1 || self.interactions.is_empty() {
            return Err("unsupported or empty cassette".into());
        }
        if (self.source == Source::Derived) != self.derived_from.is_some()
            || (self.source == Source::Derived && self.fault_note.is_none())
        {
            return Err("invalid cassette provenance".into());
        }
        for turn in &self.interactions {
            let req = &turn.request;
            let resp = &turn.response;
            if !req.path.starts_with('/')
                || req.path.starts_with("//")
                || req.path.contains(['?', '#'])
                || !matches!(req.method.as_str(), "GET" | "POST")
                || (req.method == "GET" && !req.body.is_null())
                || !(100..600).contains(&resp.status)
            {
                return Err("invalid cassette HTTP envelope".into());
            }
            for (name, value) in &req.headers {
                if !REQUEST_HEADERS.contains(&name.as_str())
                    || reqwest::header::HeaderValue::from_str(value).is_err()
                    || !match name.as_str() {
                        "authorization" => value == "Bearer",
                        "api-key" | "x-api-key" | "x-goog-api-key" => value == "key",
                        _ => true,
                    }
                {
                    return Err(
                        "cassette request headers must be allowlisted and credential-free".into(),
                    );
                }
            }
            if req
                .query
                .iter()
                .any(|(name, _)| !matches!(name.as_str(), "alt" | "model" | "api-version"))
            {
                return Err("cassette query key is outside the allowlist".into());
            }
            match (&resp.http, &resp.ws) {
                (Some(http), None) if resp.status != 101 => {
                    let mut previous = 0;
                    for &cut in &http.cuts {
                        if cut <= previous || cut >= http.body.len() {
                            return Err("HTTP cuts must be ascending interior byte offsets".into());
                        }
                        previous = cut;
                    }
                }
                (None, Some(ws)) if req.method == "GET" && resp.status == 101 => {
                    if !ws
                        .last()
                        .is_some_and(|step| matches!(step.opcode, Opcode::Close | Opcode::Loss))
                    {
                        return Err("WS scripts require explicit termination".into());
                    }
                    for (i, step) in ws.iter().enumerate() {
                        match step.opcode {
                            Opcode::Text if step.payload.is_object() => (),
                            Opcode::Close
                                if step.payload.is_null()
                                    && (i + 1 == ws.len()
                                        || matches!(
                                            (step.dir, ws[i + 1].dir, ws[i + 1].opcode),
                                            (Direction::Server, Direction::Client, Opcode::Close)
                                        ) && i + 2 == ws.len()) => {}
                            Opcode::Loss if step.payload.is_null() && i + 1 == ws.len() => (),
                            _ => return Err("invalid WS opcode or payload".into()),
                        }
                    }
                }
                _ => return Err("cassette must have exactly one applicable response body".into()),
            }
            for (name, value) in &resp.headers {
                if !matches!(
                    name.as_str(),
                    "content-type" | "retry-after" | "x-request-id"
                ) || reqwest::header::HeaderValue::from_str(value).is_err()
                {
                    return Err("cassette response header is outside the allowlist".into());
                }
            }
        }
        Ok(())
    }
}

impl Request {
    pub fn from_wire(received: &HttpRequest) -> Result<Self> {
        let mut line = received.line.split(' ');
        let (Some(method), Some(uri), Some("HTTP/1.1"), None) =
            (line.next(), line.next(), line.next(), line.next())
        else {
            return Err("invalid HTTP request line".into());
        };
        let (path, raw_query) = uri
            .split_once('?')
            .map_or((uri, None), |(p, q)| (p, Some(q)));
        let query = raw_query.map_or_else(
            || Ok(vec![]),
            |raw| {
                raw.split('&')
                    .map(|pair| {
                        pair.split_once('=')
                            .map(|(k, v)| (k.to_owned(), v.to_owned()))
                            .ok_or("invalid HTTP query")
                    })
                    .collect()
            },
        )?;
        let mut headers = vec![];
        for &name in REQUEST_HEADERS {
            for value in received.headers.get(name).into_iter().flatten() {
                let safe = match name {
                    "authorization" if value == &format!("Bearer {KEY}") => "Bearer",
                    "authorization" => return Err("unexpected loopback authorization".into()),
                    "api-key" | "x-api-key" | "x-goog-api-key" if value == KEY => "key",
                    "api-key" | "x-api-key" | "x-goog-api-key" => {
                        return Err("unexpected loopback API key".into());
                    }
                    _ => value,
                };
                headers.push((name.to_owned(), safe.to_owned()));
            }
        }
        let body = if method == "GET" {
            if !received.body.is_empty() {
                return Err("unexpected GET body".into());
            }
            Value::Null
        } else {
            parse_json(
                std::str::from_utf8(&received.body).map_err(|_| "invalid request body UTF-8")?,
            )?
        };
        Ok(Self {
            method: method.into(),
            path: path.into(),
            query,
            headers,
            body,
        })
    }

    pub fn check(&self, actual: &Self, ids: &mut Ids) -> Result<()> {
        if self.method != actual.method || self.path != actual.path || self.query != actual.query {
            return Err("request method, path or ordered query mismatch".into());
        }
        // Order between different header names is immaterial; duplicates retain wire order.
        let mut headers = self.headers.clone();
        headers.sort_by(|a, b| a.0.cmp(&b.0));
        if headers != actual.headers {
            return Err("request header mismatch".into());
        }
        ids.check(&self.body, &actual.body)
    }
}

// Explicit placeholders bind one-to-one within a named domain. Server-first IDs use
// their fixture spelling; client-first IDs (e.g. Realtime metadata) echo the actual value.
#[derive(Default)]
pub struct Ids(BTreeMap<String, BTreeMap<String, String>>);

impl Ids {
    fn marker(value: &str) -> Option<(&str, &str)> {
        value.strip_prefix("@id:")?.split_once(':')
    }

    fn bind(&mut self, domain: &str, label: &str, actual: &str) -> Result<()> {
        let ids = self.0.entry(domain.into()).or_default();
        if let Some(bound) = ids.get(label) {
            return if bound == actual {
                Ok(())
            } else {
                Err("dynamic ID reference mismatch".into())
            };
        }
        if actual.is_empty() || ids.values().any(|bound| bound == actual) {
            return Err("dynamic IDs are not one-to-one".into());
        }
        ids.insert(label.into(), actual.into());
        Ok(())
    }

    pub fn check(&mut self, expected: &Value, actual: &Value) -> Result<()> {
        self.check_at(expected, actual, "$")
    }

    fn check_at(&mut self, expected: &Value, actual: &Value, at: &str) -> Result<()> {
        match (expected, actual) {
            (Value::String(a), Value::String(b)) if Self::marker(a).is_some() => {
                let (domain, label) = Self::marker(a).unwrap();
                self.bind(domain, label, b)
                    .map_err(|e| format!("{at}: {e}"))
            }
            (Value::Object(a), Value::Object(b)) if a.len() == b.len() => {
                for (name, value) in a {
                    let path = format!("{at}.{name}");
                    self.check_at(
                        value,
                        b.get(name).ok_or_else(|| format!("{path}: absent"))?,
                        &path,
                    )?;
                }
                Ok(())
            }
            (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
                for (i, (a, b)) in a.iter().zip(b).enumerate() {
                    self.check_at(a, b, &format!("{at}[{i}]"))?;
                }
                Ok(())
            }
            _ if expected == actual => Ok(()),
            _ => Err(format!("{at}: JSON mismatch")),
        }
    }

    pub fn materialize(&mut self, value: &mut Value) -> Result<()> {
        match value {
            Value::String(value) => {
                if let Some((domain, label)) = Self::marker(value) {
                    let actual =
                        if let Some(bound) = self.0.get(domain).and_then(|ids| ids.get(label)) {
                            bound.clone()
                        } else {
                            self.bind(domain, label, label)?;
                            label.to_owned()
                        };
                    *value = actual;
                }
            }
            Value::Array(items) => {
                for item in items {
                    self.materialize(item)?;
                }
            }
            Value::Object(map) => {
                for item in map.values_mut() {
                    self.materialize(item)?;
                }
            }
            _ => (),
        }
        Ok(())
    }
}

// serde_json::Value normally overwrites duplicate keys. A recording must not conceal them.
struct Unique(Value);

impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Visitor;
        impl<'de> de::Visitor<'de> for Visitor {
            type Value = Unique;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("unique JSON")
            }
            fn visit_map<A: de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Unique, A::Error> {
                let mut out = serde_json::Map::new();
                while let Some((key, Unique(value))) = map.next_entry()? {
                    if out.insert(key, value).is_some() {
                        return Err(de::Error::custom("duplicate JSON field"));
                    }
                }
                Ok(Unique(Value::Object(out)))
            }
            fn visit_seq<A: de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Unique, A::Error> {
                let mut out = Vec::new();
                while let Some(Unique(value)) = seq.next_element()? {
                    out.push(value);
                }
                Ok(Unique(Value::Array(out)))
            }
            fn visit_bool<E: de::Error>(self, v: bool) -> std::result::Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Unique, E> {
                Ok(Unique(v.into()))
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Unique, E> {
                Ok(Unique(Value::Null))
            }
        }
        d.deserialize_any(Visitor)
    }
}

pub fn parse_json(raw: &str) -> Result<Value> {
    serde_json::from_str::<Unique>(raw)
        .map(|v| v.0)
        .map_err(|_| "invalid or duplicate JSON".into())
}
