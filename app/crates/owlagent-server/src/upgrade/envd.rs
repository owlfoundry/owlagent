//! Installs the exact upstream Envd build compatible with this application.
use super::release::{download, github_redirect};
use anyhow::{Context, Result, ensure};
use reqwest::{Client, Url, redirect::Policy};
use std::{
    fs::{self, File},
    io::{self, Read},
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Duration,
};
use tokio::io::AsyncReadExt;

pub const REQUIRED_ENVD_VERSION: &str = "1.2.2";
pub const TARGET: &str = env!("OWLAGENT_TARGET");
const MAX_EXE: u64 = 64 * 1024 * 1024;
const EXE: &str = if cfg!(windows) {
    "a13n-envd.exe"
} else {
    "a13n-envd"
};

#[derive(Clone, Copy)]
struct Pin<'a> {
    archive: &'a str,
    size: u64,
    sha256: &'a str,
}

fn artifact(target: &str) -> Result<Pin<'static>> {
    // Standard archives from release/a13n-envd-v1.2.2. A release pin changes as a unit.
    let (archive, size, sha256) = match target {
        "x86_64-unknown-linux-gnu" => (
            "a13n-envd-1.2.2-x86_64-unknown-linux-gnu.tar.gz",
            11_205_005,
            "12956c72eeb0baaca5cea75c72d61be0fd457693a0bdf35ad2c45141e40aeadc",
        ),
        "aarch64-unknown-linux-gnu" => (
            "a13n-envd-1.2.2-aarch64-unknown-linux-gnu.tar.gz",
            10_577_111,
            "a5f394c7dc3e0ae6a15b0792fa73e8fd0c24408499511930fc61aec5b5351b18",
        ),
        "x86_64-apple-darwin" => (
            "a13n-envd-1.2.2-x86_64-apple-darwin.tar.gz",
            8_976_816,
            "82ddbdf9104ebd560eb9b3f5ab5bceebd18a5044d415c7bdada77a6ed6e9a990",
        ),
        "aarch64-apple-darwin" => (
            "a13n-envd-1.2.2-aarch64-apple-darwin.tar.gz",
            8_453_870,
            "158f9eb9f93dd80cddb82c52225073dce9fceff7d967453d6778b6063892cb8c",
        ),
        "x86_64-pc-windows-msvc" => (
            "a13n-envd-1.2.2-x86_64-pc-windows-msvc.zip",
            10_260_880,
            "7a6891fd06648e16b2190e0e12b0d70d82f20d60accc27986c1140393001e7bf",
        ),
        "aarch64-pc-windows-msvc" => (
            "a13n-envd-1.2.2-aarch64-pc-windows-msvc.zip",
            9_559_334,
            "9b6f0c9173188f875e73a131932002ed273afe7ef99435a6a2a2144c6b716e44",
        ),
        _ => anyhow::bail!("no compatible a13n-envd build for {target}"),
    };
    Ok(Pin {
        archive,
        size,
        sha256,
    })
}

pub(crate) fn path(root: &Path) -> PathBuf {
    root.join("runtimes/envd")
        .join(REQUIRED_ENVD_VERSION)
        .join(TARGET)
        .join(EXE)
}

pub(crate) struct Distribution {
    mirror: Url,
    github: Url,
    mirror_http: Client,
    github_http: Client,
}

pub(crate) struct Candidate {
    stage: tempfile::TempDir,
    destination: PathBuf,
}

impl Candidate {
    pub(crate) fn publish(self) -> Result<()> {
        if let Some(meta) = metadata(&self.destination)? {
            ensure!(
                meta.is_file() && !meta.is_symlink(),
                "unsafe runtime installation path"
            );
        }
        // The candidate is on the same volume. The current binary is not changed
        // until an atomic replacement; an error leaves it available for restart.
        fs::rename(self.stage.path().join(EXE), &self.destination)?;
        Ok(())
    }
}

impl Distribution {
    pub(crate) fn production() -> Result<Self> {
        let client = || {
            Client::builder()
                .https_only(true)
                .no_proxy()
                .connect_timeout(Duration::from_secs(5))
                .timeout(Duration::from_secs(45))
        };
        Ok(Self {
            mirror: format!("https://dl.owlfoundry.org/owlagent/envd/v{REQUIRED_ENVD_VERSION}/").parse()?,
            github: format!("https://github.com/converge-ai-labs/agent-foundation/releases/download/release/a13n-envd-v{REQUIRED_ENVD_VERSION}/").parse()?,
            mirror_http: client().redirect(Policy::none()).build()?,
            github_http: client().redirect(github_redirect()).build()?,
        })
    }

    pub(crate) async fn prepare(&self, root: &Path) -> Result<Candidate> {
        self.prepare_pinned(root, artifact(TARGET)?).await
    }

    async fn prepare_pinned(&self, root: &Path, pin: Pin<'_>) -> Result<Candidate> {
        let mut dir = root.to_owned();
        for part in ["runtimes", "envd", REQUIRED_ENVD_VERSION, TARGET] {
            dir.push(part);
            if let Some(meta) = metadata(&dir)? {
                ensure!(
                    meta.is_dir() && !meta.is_symlink(),
                    "unsafe runtime installation directory"
                );
            }
            crate::files::private_dir(&dir)?;
        }
        let stage = tempfile::Builder::new()
            .prefix(".install-")
            .tempdir_in(&dir)?;
        let archive = stage.path().join("archive");
        let mirror = download(
            &self.mirror_http,
            self.mirror.join(pin.archive)?,
            &archive,
            pin.size,
            pin.sha256,
        )
        .await;
        if let Err(error) = mirror {
            download(
                &self.github_http,
                self.github.join(pin.archive)?,
                &archive,
                pin.size,
                pin.sha256,
            )
            .await
            .context(format!("mirror failed: {error:#}"))?;
        }
        let os_path = stage.path().join(EXE);
        let for_unpack = os_path.clone();
        tokio::task::spawn_blocking(move || unpack(File::open(archive)?, &for_unpack)).await??;
        check_version(&os_path).await?;
        Ok(Candidate {
            stage,
            destination: dir.join(EXE),
        })
    }
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(meta) => Ok(Some(meta)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

async fn check_version(path: &Path) -> Result<()> {
    let mut command = tokio::process::Command::new(path);
    command
        .arg("--version")
        .env_clear()
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    let valid = tokio::time::timeout(Duration::from_secs(5), async {
        let mut child = command.spawn()?;
        let mut text = String::new();
        let len = child
            .stdout
            .take()
            .context("version stdout")?
            .take(2048)
            .read_to_string(&mut text)
            .await?;
        ensure!(len < 2048, "envd version output too large");
        Ok::<_, anyhow::Error>(
            child.wait().await?.success()
                && text.trim() == format!("a13n-envd {REQUIRED_ENVD_VERSION}"),
        )
    })
    .await??;
    ensure!(
        valid,
        "downloaded executable did not report a13n-envd {REQUIRED_ENVD_VERSION}"
    );
    Ok(())
}

fn unpack(archive: File, path: &Path) -> Result<()> {
    let mut output = File::create_new(path)?;
    let mut found = false;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut archive =
            tar::Archive::new(flate2::read::GzDecoder::new(archive).take(MAX_EXE + 1024 * 1024));
        for (index, entry) in archive.entries()?.enumerate() {
            ensure!(index < 32, "oversized envd archive inventory");
            let entry = entry?;
            let name = entry.path()?;
            check_entry(&name, entry.header().entry_type().is_file())?;
            if name == Path::new(EXE) {
                copy_exe(entry, &mut output, &mut found)?;
            }
        }
        output.set_permissions(fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(windows)]
    {
        let mut archive = zip::ZipArchive::new(archive)?;
        ensure!(archive.len() <= 32, "oversized envd archive inventory");
        for index in 0..archive.len() {
            let entry = archive.by_index(index)?;
            let name = entry.enclosed_name().context("unsafe zip entry")?;
            check_entry(&name, entry.is_file() && !entry.is_symlink())?;
            if name == Path::new(EXE) {
                copy_exe(entry, &mut output, &mut found)?;
            }
        }
    }
    ensure!(found, "archive has no envd executable");
    output.sync_all()?;
    Ok(())
}

fn check_entry(path: &Path, file: bool) -> Result<()> {
    let mut components = path.components();
    ensure!(
        file && matches!(components.next(), Some(Component::Normal(_)))
            && components.next().is_none(),
        "unsafe envd archive entry"
    );
    Ok(())
}

fn copy_exe(entry: impl Read, output: &mut File, found: &mut bool) -> Result<()> {
    ensure!(!*found, "duplicate envd executable");
    let size = io::copy(&mut entry.take(MAX_EXE + 1), output)?;
    ensure!(size > 0 && size <= MAX_EXE, "invalid envd executable size");
    *found = true;
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use axum::{Router, http::StatusCode, routing::get};
    use sha2::{Digest, Sha256};
    use std::sync::{Arc, Mutex};

    fn archive(script: &[u8]) -> Vec<u8> {
        let compressed = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        let mut tar = tar::Builder::new(compressed);
        let mut header = tar::Header::new_gnu();
        header.set_size(script.len() as u64);
        header.set_mode(0o700);
        tar.append_data(&mut header, EXE, script).unwrap();
        tar.into_inner().unwrap().finish().unwrap()
    }

    #[tokio::test]
    async fn pinned_installer_uses_mirror_first_and_never_promotes_unverified_bytes() {
        let script = b"#!/bin/sh\nprintf 'a13n-envd 1.2.2\\n'\n";
        let good = archive(script);
        let wrong_version = archive(b"#!/bin/sh\nprintf 'a13n-envd 9.9.9\\n'\n");
        let root = tempfile::tempdir().unwrap();
        let modes = ["mirror", "fallback", "size", "sha256", "version"];
        let calls = Arc::new(Mutex::new(Vec::new()));
        for mode in modes {
            let urls = calls.clone();
            let archive = if mode == "version" {
                &wrong_version
            } else {
                &good
            };
            let pin_sha = hex::encode(Sha256::digest(archive));
            let pin = Pin {
                archive: "asset",
                size: archive.len() as u64,
                sha256: &pin_sha,
            };
            let download = archive.clone();
            let router = Router::new().route(
                "/{source}/asset",
                get(
                    async move |axum::extract::Path(source): axum::extract::Path<String>| {
                        urls.lock().unwrap().push(source.clone());
                        let mut payload = download.clone();
                        match mode {
                            "fallback" if source == "mirror" => (StatusCode::NOT_FOUND, Vec::new()),
                            "size" => {
                                payload.pop();
                                (StatusCode::OK, payload)
                            }
                            "sha256" => {
                                payload[0] ^= 1;
                                (StatusCode::OK, payload)
                            }
                            _ => (StatusCode::OK, payload),
                        }
                    },
                ),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let task = tokio::spawn(async move {
                axum::serve(listener, router).await.unwrap();
            });
            let client = Client::builder().no_proxy().build().unwrap();
            let distribution = Distribution {
                mirror: format!("http://{addr}/mirror/").parse().unwrap(),
                github: format!("http://{addr}/github/").parse().unwrap(),
                mirror_http: client.clone(),
                github_http: client,
            };
            let result = distribution.prepare_pinned(root.path(), pin).await;
            if matches!(mode, "mirror" | "fallback") {
                result.unwrap().publish().unwrap();
            } else {
                assert!(result.is_err(), "{mode} must fail");
            }
            assert_eq!(fs::read(path(root.path())).unwrap(), script);
            let expected = if matches!(mode, "mirror" | "version") {
                vec!["mirror"]
            } else {
                vec!["mirror", "github"]
            };
            assert_eq!(std::mem::take(&mut *calls.lock().unwrap()), expected);
            task.abort();
        }
    }
}
