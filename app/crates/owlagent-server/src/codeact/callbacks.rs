use super::{Fault, Limits, Result};
use owlagent::harness::capability::codeact::CodeActCallbacks;
use owlagent_protocol::worker::{Catalog, Failure, Method, Settlement};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Semaphore, task::JoinSet};

pub(super) struct Callbacks {
    sdk: Option<CodeActCallbacks>,
    store: Option<super::store::Store>,
    limits: Limits,
    pub printed: String,
    calls: JoinSet<Settlement>,
    timers: JoinSet<Settlement>,
    ready: BTreeMap<u32, Settlement>,
    slots: Arc<Semaphore>,
    remaining: usize,
}

impl Callbacks {
    pub fn new(
        sdk: Option<CodeActCallbacks>,
        store: Option<super::store::Store>,
        limits: Limits,
    ) -> Self {
        Self {
            sdk,
            store,
            limits,
            printed: String::new(),
            calls: JoinSet::new(),
            timers: JoinSet::new(),
            ready: BTreeMap::new(),
            slots: Arc::new(Semaphore::new(limits.concurrency)),
            remaining: limits.tool_calls,
        }
    }

    pub fn catalog(&self) -> Result<Catalog> {
        let raw = self
            .sdk
            .as_ref()
            .map(CodeActCallbacks::catalog)
            .transpose()
            .map_err(|_| Fault::Script)?
            .unwrap_or_default();
        let mut catalog = Catalog {
            functions: BTreeMap::new(),
            outputs: BTreeMap::new(),
        };
        let mut names = BTreeSet::new();
        for (name, output) in raw["direct"]
            .as_object()
            .into_iter()
            .flat_map(|m| m.keys())
            .map(|s| (s.as_str(), false))
            .chain(
                raw["controls"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(|s| (s, false)),
            )
            .chain(
                raw["outputs"]
                    .as_object()
                    .into_iter()
                    .flat_map(|m| m.keys())
                    .map(|s| (s.as_str(), true)),
            )
        {
            let mut key: String = name
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                .collect();
            if key.starts_with(|c: char| c.is_ascii_digit()) {
                key.insert(0, '_');
            }
            if key.is_empty()
                || !names.insert(key.clone())
                || matches!(key.as_str(), "store" | "load" | "forget" | "print")
            {
                return Err(Fault::Script);
            }
            let target = if output {
                &mut catalog.outputs
            } else {
                &mut catalog.functions
            };
            target.insert(key, name.into());
        }
        Ok(catalog)
    }

    async fn wait(&mut self, ids: &[u32]) -> Result<Value> {
        loop {
            if let Some(settled) = ids.iter().find_map(|id| self.ready.remove(id)) {
                return Ok(json!([settled]));
            }
            let next = tokio::select! {
                next = self.calls.join_next(), if !self.calls.is_empty() => next,
                next = self.timers.join_next(), if !self.timers.is_empty() => next,
                else => return Err(Fault::Script),
            };
            let value = next.ok_or(Fault::Script)?.map_err(|_| Fault::Script)?;
            self.ready.insert(value.monty_call_id, value);
        }
    }

    async fn drain(&mut self) -> Result<()> {
        while let Some(reply) = self.calls.join_next().await {
            reply.map_err(|_| Fault::Script)?;
        }
        Ok(())
    }

    pub fn seal(&self) {
        self.slots.close();
    }

    pub fn finish(&self) -> Result<()> {
        // Monty discards the timeout future when asyncio.wait wakes early.
        // Timers have no host effects and are reaped unconditionally in close().
        if !self.calls.is_empty() || !self.ready.is_empty() {
            return Err(Fault::Script);
        }
        Ok(())
    }

    pub async fn close(&mut self) {
        self.timers.shutdown().await;
        if tokio::time::timeout(Duration::from_secs(2), self.drain())
            .await
            .is_err()
        {
            self.calls.shutdown().await;
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "dispatch from the closed worker callback vocabulary"
    )]
    pub async fn dispatch(
        &mut self,
        method: Method,
        keys: &mut BTreeSet<String>,
    ) -> Result<Option<Value>> {
        let result = match method {
            Method::Print { text } => {
                if let Some(sdk) = &self.sdk {
                    sdk.print(&text).map_err(|_| Fault::OutputLimit)?;
                } else {
                    if text.len().saturating_add(self.printed.len()) > self.limits.output_bytes {
                        return Err(Fault::OutputLimit);
                    }
                    self.printed.push_str(&text);
                }
                Value::Null
            }
            Method::Store { key, value } => {
                if let Some(store) = &self.store {
                    store.write(key.clone(), Some(value), self.limits).await?;
                } else {
                    self.sdk
                        .as_ref()
                        .ok_or(Fault::Script)?
                        .store(&key, value)
                        .map_err(|_| Fault::Script)?;
                }
                keys.insert(key);
                Value::Null
            }
            Method::Load { key: Some(key) } => {
                if let Some(store) = &self.store {
                    store.read().await?.remove(&key).ok_or(Fault::Script)?
                } else {
                    self.sdk
                        .as_ref()
                        .ok_or(Fault::Script)?
                        .load(&key)
                        .map_err(|_| Fault::Script)?
                        .ok_or(Fault::Script)?
                }
            }
            Method::Load { key: None } => {
                if let Some(store) = &self.store {
                    json!(store.read().await?.keys().collect::<Vec<_>>())
                } else {
                    json!(keys)
                }
            }
            Method::Forget { key } => {
                let deleted = if let Some(store) = &self.store {
                    store.write(key.clone(), None, self.limits).await?
                } else {
                    self.sdk
                        .as_ref()
                        .ok_or(Fault::Script)?
                        .forget(&key)
                        .map_err(|_| Fault::Script)?
                };
                keys.remove(&key);
                Value::Bool(deleted)
            }
            Method::StartCall {
                monty_call_id,
                name,
                kwargs,
            } => {
                self.remaining = self.remaining.checked_sub(1).ok_or(Fault::Script)?;
                let sdk = self.sdk.clone().ok_or(Fault::Script)?;
                let slots = self.slots.clone();
                self.calls.spawn(async move {
                    let Ok(_permit) = slots.acquire().await else {
                        return Settlement {
                            monty_call_id,
                            outcome: Err(Failure::Script),
                        };
                    };
                    let outcome = sdk.call(name, kwargs).await.map_err(|_| Failure::Script);
                    Settlement {
                        monty_call_id,
                        outcome,
                    }
                });
                Value::Bool(true)
            }
            Method::StartSleep {
                monty_call_id,
                seconds,
            } => {
                if self.timers.len() >= 1024 {
                    return Err(Fault::Script);
                }
                let delay = Duration::try_from_secs_f64(seconds).map_err(|_| Fault::Script)?;
                self.timers.spawn(async move {
                    tokio::time::sleep(delay).await;
                    Settlement {
                        monty_call_id,
                        outcome: Ok(Value::Null),
                    }
                });
                Value::Bool(true)
            }
            Method::AwaitFutures { monty_call_ids } => self.wait(&monty_call_ids).await?,
            Method::SubmitOutput { name, kwargs } => {
                self.drain().await?;
                self.sdk
                    .as_ref()
                    .ok_or(Fault::Script)?
                    .submit(name, kwargs)
                    .map_err(|_| Fault::Script)?;
                return Ok(None);
            }
            _ => return Err(Fault::Script),
        };
        Ok(Some(result))
    }
}
