//! The daemon lock establishes a single file owner. Both SDK store modes
//! serialize transitions here; an unresolved reservation never times out.
use crate::files;
use anyhow::{Result, ensure};
use owlagent::{
    BoxFuture, ProtectedFilesGuard,
    model::oauth::{
        AtomicRecord, AtomicStore, CredentialScope, CredentialSet, GrantDetails, Reservation,
        Resolution, SingleOwnerStore, StoreError, Version,
    },
    protect_local_files,
};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::SystemTime,
};
use uuid::Uuid;

pub fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T> {
    let m = fs::symlink_metadata(path)?;
    ensure!(m.is_file(), "invalid private file");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        ensure!(
            m.permissions().mode() & 0o777 == 0o600,
            "credential files must be private"
        );
    }
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}
pub fn write<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    Ok(files::publish(path, &serde_json::to_vec(value)?)?)
}
#[derive(Clone, Serialize, Deserialize)]
struct Grant {
    persistence: String,
    provider_family: String,
    issuer: String,
    account: String,
    application: String,
    tenant: Option<String>,
    generation: u64,
    expires_at: SystemTime,
    access_token: String,
    refresh_token: Option<String>,
    details: GrantDetails,
}
impl From<&CredentialSet> for Grant {
    fn from(set: &CredentialSet) -> Self {
        let s = set.scope();
        Self {
            persistence: s.persistence.clone(),
            provider_family: s.provider_family.clone(),
            issuer: s.issuer.clone(),
            account: s.account.clone(),
            application: s.application.clone(),
            tenant: s.tenant.clone(),
            generation: set.generation(),
            expires_at: set.expires_at(),
            access_token: set.access_token().to_owned(),
            refresh_token: set.refresh_token().map(str::to_owned),
            details: set.details().clone(),
        }
    }
}
impl Grant {
    fn scope(&self) -> CredentialScope {
        CredentialScope {
            persistence: self.persistence.clone(),
            provider_family: self.provider_family.clone(),
            issuer: self.issuer.clone(),
            account: self.account.clone(),
            application: self.application.clone(),
            tenant: self.tenant.clone(),
        }
    }
    fn set(&self) -> Result<CredentialSet, StoreError> {
        CredentialSet::new(
            self.scope(),
            self.generation,
            self.expires_at,
            self.access_token.clone(),
            self.refresh_token.clone(),
        )
        .map(|s| s.with_details(self.details.clone()))
        .map_err(|_| StoreError)
    }
}
#[derive(Clone, Serialize, Deserialize)]
struct Record {
    grant: Grant,
    revision: Uuid,
    publication: Option<Uuid>,
    reserved: Option<Uuid>,
    retired: bool,
    id_token: Option<String>,
    client_secret: Option<String>,
}
pub struct Account {
    path: PathBuf,
    _guard: ProtectedFilesGuard,
    state: Arc<Mutex<Record>>,
}
impl Account {
    pub fn open(path: PathBuf) -> Result<Self> {
        let guard = protect_local_files([path.clone()]);
        let record = read(&path)?;
        Ok(Self {
            path,
            _guard: guard,
            state: Arc::new(Mutex::new(record)),
        })
    }
    pub fn prepare(
        path: PathBuf,
        set: &CredentialSet,
        id_token: Option<String>,
        client_secret: Option<String>,
    ) -> Self {
        let guard = protect_local_files([path.clone()]);
        let record = Record {
            grant: set.into(),
            revision: Uuid::new_v4(),
            publication: None,
            reserved: None,
            retired: false,
            id_token,
            client_secret,
        };
        Self {
            path,
            _guard: guard,
            state: Arc::new(Mutex::new(record)),
        }
    }
    pub fn publish(&self, predecessor: Option<&Self>) -> Result<()> {
        let mut old = predecessor.map(|a| a.state.lock().unwrap());
        write(&self.path, &*self.state.lock().unwrap())?;
        if let Some(record) = old.as_mut() {
            // Fence a stale rotation owner before releasing the account lock.
            record.retired = true;
        }
        Ok(())
    }
    pub fn scope(&self) -> CredentialScope {
        self.state.lock().unwrap().grant.scope()
    }
    pub fn client_secret(&self) -> Option<String> {
        self.state.lock().unwrap().client_secret.clone()
    }
    /// The fixed `ChatGPT` transcription exchange uses an already-current Codex
    /// grant. A reserved rotation or retired grant is never used here.
    pub(super) fn codex_transcription_grant(&self) -> Option<(String, String)> {
        let state = self.state.lock().unwrap();
        let grant = &state.grant;
        (!state.retired
            && state.reserved.is_none()
            && grant.provider_family == "codex"
            && grant.expires_at > SystemTime::now())
        .then(|| (grant.access_token.clone(), grant.account.clone()))
    }

    pub fn status(&self) -> &'static str {
        let r = self.state.lock().unwrap();
        if r.retired {
            "retired"
        } else if r.reserved.is_some() {
            "reserved"
        } else {
            "current"
        }
    }
    pub fn logout(&self) -> Result<()> {
        let mut r = self.state.lock().unwrap();
        r.retired = true;
        fs::remove_file(&self.path)?;
        #[cfg(unix)]
        fs::File::open(self.path.parent().unwrap())?.sync_all()?;
        Ok(())
    }
    async fn change(
        &self,
        f: impl FnOnce(&mut Record) -> Result<bool, StoreError> + Send + 'static,
    ) -> Result<bool, StoreError> {
        let path = self.path.clone();
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || {
            let mut lock = state.lock().map_err(|_| StoreError)?;
            if lock.retired {
                return Ok(false);
            }
            let mut candidate = lock.clone();
            if !f(&mut candidate)? {
                return Ok(false);
            }
            if write(&path, &candidate).is_err() {
                lock.retired = true;
                return Err(StoreError);
            }
            *lock = candidate;
            Ok(true)
        })
        .await
        .map_err(|_| StoreError)?
    }
}
impl SingleOwnerStore for Account {
    fn load<'a>(
        &'a self,
        s: &'a CredentialScope,
    ) -> BoxFuture<'a, Result<CredentialSet, StoreError>> {
        Box::pin(async move {
            let r = self.state.lock().map_err(|_| StoreError)?;
            if r.retired || r.reserved.is_some() || &r.grant.scope() != s {
                return Err(StoreError);
            }
            r.grant.set()
        })
    }
    fn save<'a>(&'a self, set: &'a CredentialSet) -> BoxFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let set = set.clone();
            self.change(move |r| {
                if set.scope() != &r.grant.scope()
                    || set.generation() < r.grant.generation
                    || r.reserved.is_some()
                {
                    return Err(StoreError);
                }
                if set.generation() == r.grant.generation && r.grant.set()? != set {
                    return Err(StoreError);
                }
                r.grant = (&set).into();
                r.revision = Uuid::new_v4();
                Ok(true)
            })
            .await?
            .then_some(())
            .ok_or(StoreError)
        })
    }
}
impl AtomicStore for Account {
    fn read<'a>(
        &'a self,
        s: &'a CredentialScope,
    ) -> BoxFuture<'a, Result<AtomicRecord, StoreError>> {
        Box::pin(async move {
            let r = self.state.lock().map_err(|_| StoreError)?;
            if &r.grant.scope() != s {
                return Err(StoreError);
            }
            Ok(if r.retired {
                AtomicRecord::Retired {
                    scope: s.clone(),
                    generation: r.grant.generation,
                }
            } else if let Some(operation) = r.reserved {
                AtomicRecord::Reserved(Reservation {
                    scope: s.clone(),
                    generation: r.grant.generation,
                    operation,
                    reserved_revision: r.revision,
                })
            } else {
                AtomicRecord::Current {
                    credentials: r.grant.set()?,
                    revision: r.revision,
                    publication: r.publication,
                }
            })
        })
    }
    fn reserve<'a>(
        &'a self,
        v: Version,
        reservation: &'a Reservation,
    ) -> BoxFuture<'a, Result<bool, StoreError>> {
        let a = reservation.clone();
        Box::pin(self.change(move |r| {
            if r.reserved.is_some()
                || r.grant.scope() != a.scope
                || r.grant.generation != v.generation
                || v.generation != a.generation
                || v.revision != r.revision
                || v.revision == a.reserved_revision
            {
                return Ok(false);
            }
            r.revision = a.reserved_revision;
            r.reserved = Some(a.operation);
            Ok(true)
        }))
    }
    fn resolve<'a>(
        &'a self,
        reservation: &'a Reservation,
        resolution: Resolution,
    ) -> BoxFuture<'a, Result<bool, StoreError>> {
        let a = reservation.clone();
        Box::pin(self.change(move |r| {
            if r.reserved != Some(a.operation)
                || r.revision != a.reserved_revision
                || r.grant.generation != a.generation
                || r.grant.scope() != a.scope
            {
                return Ok(false);
            }
            match resolution {
                Resolution::Publish(set) => {
                    if set.scope() != &a.scope
                        || a.generation.checked_add(1) != Some(set.generation())
                    {
                        return Err(StoreError);
                    }
                    r.grant = set.as_ref().into();
                    r.publication = Some(a.operation);
                }
                Resolution::Retire => r.retired = true,
                Resolution::ReleaseNotDispatched => (),
            }
            r.reserved = None;
            r.revision = Uuid::new_v4();
            Ok(true)
        }))
    }
}
