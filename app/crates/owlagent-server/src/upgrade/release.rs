use anyhow::{Context, Result, ensure};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use owlagent_protocol::{UpdateSelection, UpdateSource};
use reqwest::{Client, Url, redirect::Policy};
use ring::signature::{ED25519, UnparsedPublicKey};
use semver::Version;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, io, path::Path, time::Duration};
use tokio::io::AsyncWriteExt;

const MAX_ARCHIVE: u64 = 128 * 1024 * 1024;
const MAX_EXE: u64 = 512 * 1024 * 1024;
const TARGET: &str = env!("OWLAGENT_TARGET");

#[derive(Deserialize)]
struct Manifest {
    schema: u32,
    product: String,
    tag: String,
    version: Version,
    protocol_version: u32,
    breaking: bool,
    min_auto_upgrade_from: Version,
    targets: Vec<Artifact>,
}

#[derive(Deserialize)]
struct Artifact {
    target: String,
    archive_name: String,
    size: u64,
    sha256: String,
}

#[derive(Deserialize)]
struct Signatures {
    schema: u32,
    signatures: Vec<Signature>,
}

#[derive(Deserialize)]
struct Signature {
    key_id: String,
    sig_b64: String,
}

#[derive(Deserialize)]
struct GithubRelease {
    tag_name: String,
    draft: bool,
    prerelease: bool,
    #[serde(default)]
    assets: Vec<GithubAsset>,
}

#[derive(Deserialize)]
struct GithubAsset {
    name: String,
}

#[derive(Deserialize, Serialize)]
struct Watermark {
    version: Version,
    manifest_sha256: String,
}

pub(super) struct Release {
    pub version: Version,
    pub source: UpdateSource,
}

pub(crate) struct Distribution {
    mirror: Url,
    github: Url,
    api: Url,
    keys: BTreeMap<String, [u8; 32]>,
    mirror_http: Client,
    github_http: Client,
}

impl Distribution {
    pub fn production() -> Result<Self> {
        let keys: BTreeMap<String, String> =
            serde_json::from_str(option_env!("OWLAGENT_RELEASE_PUBLIC_KEYS").unwrap_or("{}"))?;
        Self::new(
            "https://dl.owlfoundry.org/owlagent/",
            "https://github.com/owlfoundry/owlagent/releases/download/",
            "https://api.github.com/repos/owlfoundry/owlagent/releases",
            keys.into_iter()
                .map(|(id, key)| {
                    Ok((
                        id,
                        hex::decode(key)?
                            .try_into()
                            .ok()
                            .context("invalid Ed25519 public key size")?,
                    ))
                })
                .collect::<Result<_>>()?,
        )
    }

    pub(super) fn new(
        mirror: &str,
        github: &str,
        api: &str,
        keys: BTreeMap<String, [u8; 32]>,
    ) -> Result<Self> {
        let client = || {
            Client::builder()
                .user_agent("OwlAgent-Updater/1")
                .timeout(Duration::from_secs(60))
        };
        Ok(Self {
            mirror: mirror.parse()?,
            github: github.parse()?,
            api: api.parse()?,
            keys,
            mirror_http: client().redirect(Policy::none()).build()?,
            github_http: client().redirect(github_redirect()).build()?,
        })
    }

    pub(super) async fn resolve(
        &self,
        selection: &UpdateSelection,
        installed: &Version,
        watermark: &Path,
        stage: Option<&Path>,
    ) -> Result<Release> {
        ensure!(
            !self.keys.is_empty(),
            "this build has no trusted OwlAgent release public key"
        );
        let pinned = selection
            .version
            .as_deref()
            .map(|tag| parse_tag(tag).map(|_| tag))
            .transpose()?;
        match selection.source {
            UpdateSource::Auto => {
                match self
                    .origin(UpdateSource::Mirror, pinned, installed, watermark, stage)
                    .await
                {
                    Ok(release) => Ok(release),
                    Err(mirror) => self
                        .origin(UpdateSource::Github, pinned, installed, watermark, stage)
                        .await
                        .with_context(|| {
                            format!("mirror rejected: {mirror:#}; GitHub fallback failed")
                        }),
                }
            }
            source => {
                self.origin(source, pinned, installed, watermark, stage)
                    .await
            }
        }
    }

    async fn github_latest(&self) -> Result<String> {
        let mut best: Option<Version> = None;
        for page in 1..=5 {
            let mut url = self.api.clone();
            url.query_pairs_mut()
                .append_pair("per_page", "100")
                .append_pair("page", &page.to_string());
            let bytes = bounded(&self.github_http, url, 8 * 1024 * 1024).await?;
            let releases: Vec<GithubRelease> = serde_json::from_slice(&bytes)?;
            let last = releases.len() < 100;
            for release in releases {
                if !release.draft
                    && !release.prerelease
                    && release
                        .assets
                        .iter()
                        .any(|asset| asset.name == "release-manifest.json")
                    && let Ok(version) = parse_tag(&release.tag_name)
                    && version.pre.is_empty()
                    && best.as_ref().is_none_or(|known| version > *known)
                {
                    best = Some(version);
                }
            }
            if last {
                break;
            }
        }
        Ok(format!(
            "v{}",
            best.context("no stable OwlAgent application release")?
        ))
    }

    async fn origin(
        &self,
        source: UpdateSource,
        pinned: Option<&str>,
        installed: &Version,
        watermark: &Path,
        stage: Option<&Path>,
    ) -> Result<Release> {
        let (http, base) = if source == UpdateSource::Mirror {
            (&self.mirror_http, &self.mirror)
        } else {
            (&self.github_http, &self.github)
        };
        let (tag, pointer) = if let Some(tag) = pinned {
            (tag.to_owned(), None)
        } else if source == UpdateSource::Mirror {
            let bytes = bounded(http, base.join("latest")?, 256).await?;
            let (tag, digest) = std::str::from_utf8(&bytes)?
                .strip_suffix('\n')
                .context("invalid latest line")?
                .split_once(' ')
                .context("invalid latest pointer")?;
            ensure!(
                parse_tag(tag)?.pre.is_empty() && digest_valid(digest),
                "invalid stable latest pointer"
            );
            (tag.to_owned(), Some(digest.to_owned()))
        } else {
            (self.github_latest().await?, None)
        };
        let base = base.join(&format!("{tag}/"))?;
        let raw = bounded(http, base.join("release-manifest.json")?, 256 * 1024).await?;
        let signatures = bounded(http, base.join("release-manifest.sig")?, 16 * 1024).await?;
        let (manifest, digest) = self.verify(&raw, &signatures, &tag, pointer.as_deref())?;
        // Serialize only compare-and-publish, not the outbound requests.
        let watermark = watermark.to_owned();
        let version = manifest.version.clone();
        let installed_version = installed.clone();
        tokio::task::spawn_blocking(move || {
            let file = super::lock_file(&watermark.with_extension("lock"))?;
            file.lock()?;
            let current = super::read_optional::<Watermark>(&watermark)?;
            if check_floor(&version, &digest, &installed_version, current.as_ref())? {
                super::write_json(
                    &watermark,
                    &Watermark {
                        version,
                        manifest_sha256: digest,
                    },
                )?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        let target = manifest
            .targets
            .iter()
            .find(|item| item.target == TARGET)
            .context("release does not support this platform")?;
        let suffix = if cfg!(windows) { "zip" } else { "tar.gz" };
        ensure!(
            target.archive_name == format!("owlagent-{}-{TARGET}.{suffix}", manifest.version),
            "unexpected archive name"
        );
        ensure!(
            target.size > 0 && target.size <= MAX_ARCHIVE && digest_valid(&target.sha256),
            "invalid artifact metadata"
        );
        if manifest.version > *installed {
            ensure!(
                *installed >= manifest.min_auto_upgrade_from
                    && !manifest.breaking
                    && manifest.protocol_version == owlagent_protocol::VERSION,
                "this release requires a manual or stepped upgrade"
            );
            if let Some(path) = stage {
                let dir =
                    tempfile::tempdir_in(path.parent().context("missing staging directory")?)?;
                let archive = dir.path().join("archive");
                download(
                    http,
                    base.join(&target.archive_name)?,
                    &archive,
                    target.size,
                    &target.sha256,
                )
                .await?;
                let archive = fs::File::open(archive)?;
                unpack(archive, path)?;
            }
        }
        Ok(Release {
            version: manifest.version,
            source,
        })
    }

    fn verify(
        &self,
        raw: &[u8],
        sig: &[u8],
        tag: &str,
        pointer: Option<&str>,
    ) -> Result<(Manifest, String)> {
        let envelope: Signatures = serde_json::from_slice(sig)?;
        ensure!(
            envelope.schema == 1
                && envelope.signatures.iter().any(|sig| {
                    self.keys
                        .get(&sig.key_id)
                        .zip(STANDARD.decode(&sig.sig_b64).ok())
                        .is_some_and(|(key, sig)| {
                            UnparsedPublicKey::new(&ED25519, key)
                                .verify(raw, &sig)
                                .is_ok()
                        })
                }),
            "no valid Ed25519 release signature"
        );
        let manifest: Manifest = serde_json::from_slice(raw)?;
        let digest = hex::encode(Sha256::digest(raw));
        ensure!(
            manifest.schema == 1
                && manifest.product == "owlagent"
                && manifest.tag == tag
                && manifest.version == parse_tag(tag)?,
            "release identity does not match requested tag"
        );
        ensure!(
            pointer.is_none_or(|expected| expected == digest),
            "latest pointer manifest digest mismatch"
        );
        Ok((manifest, digest))
    }
}

fn parse_tag(tag: &str) -> Result<Version> {
    let version: Version = tag
        .strip_prefix("v")
        .context("expected vX.Y.Z tag")?
        .parse()?;
    ensure!(
        version.build.is_empty() && tag != "v0.0.0-dev" && format!("v{version}") == tag,
        "invalid app release tag"
    );
    Ok(version)
}

pub(super) async fn replacement_guard(watermark: &Path, version: &Version) -> Result<fs::File> {
    // A concurrent check may verify a newer release while this archive downloads.
    // Fence the final floor check and binary promotion together.
    let guard = super::wait_exclusive(&watermark.with_extension("lock")).await?;
    if let Some(watermark) = super::read_optional::<Watermark>(watermark)? {
        ensure!(
            *version >= watermark.version,
            "verified high-water mark advanced while staging this release"
        );
    }
    Ok(guard)
}

fn check_floor(
    version: &Version,
    digest: &str,
    installed: &Version,
    watermark: Option<&Watermark>,
) -> Result<bool> {
    ensure!(
        version >= installed,
        "release is older than the installed version"
    );
    if let Some(known) = watermark {
        ensure!(
            version >= &known.version,
            "release is older than the verified high-water mark"
        );
        ensure!(
            version != &known.version || digest == known.manifest_sha256,
            "conflicting manifest for the verified high-water mark"
        );
    }
    Ok(version.pre.is_empty() && watermark.is_none_or(|w| version > &w.version))
}

fn digest_valid(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

async fn response(http: &Client, url: Url) -> Result<reqwest::Response> {
    let response = http.get(url).send().await?;
    ensure!(response.status().is_success(), "HTTP {}", response.status());
    Ok(response)
}

async fn bounded(http: &Client, url: Url, max: usize) -> Result<Vec<u8>> {
    let mut response = response(http, url).await?;
    ensure!(
        response.content_length().is_none_or(|n| n <= max as u64),
        "response is too large"
    );
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        ensure!(chunk.len() <= max - body.len(), "response is too large");
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub(super) fn github_redirect() -> Policy {
    Policy::custom(|attempt| {
        if attempt.previous().len() < 4
            && attempt.url().scheme() == "https"
            && attempt.url().host_str().is_some_and(|host| {
                host == "github.com" || host.ends_with(".githubusercontent.com")
            })
        {
            attempt.follow()
        } else {
            attempt.error("unexpected GitHub release redirect")
        }
    })
}

pub(super) async fn download(
    http: &Client,
    url: Url,
    path: &Path,
    expected_size: u64,
    expected_sha256: &str,
) -> Result<()> {
    let mut response = response(http, url).await?;
    ensure!(
        response.content_length().is_none_or(|n| n == expected_size),
        "artifact size mismatch"
    );
    let mut file = tokio::fs::File::create(path).await?;
    let mut size = 0;
    let mut digest = Sha256::new();
    while let Some(chunk) = response.chunk().await? {
        size += chunk.len() as u64;
        ensure!(size <= expected_size, "artifact size mismatch");
        digest.update(&chunk);
        file.write_all(&chunk).await?;
    }
    ensure!(
        size == expected_size && hex::encode(digest.finalize()) == expected_sha256,
        "artifact size or SHA-256 mismatch"
    );
    file.flush().await?;
    Ok(())
}

fn unpack(archive: fs::File, path: &Path) -> Result<()> {
    let named =
        tempfile::NamedTempFile::new_in(path.parent().context("missing staging directory")?)?;
    let mut output = named.reopen()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(archive));
        let mut found = false;
        for entry in archive.entries()? {
            let mut entry = entry?;
            if entry.path()? == Path::new("owlagent") {
                ensure!(
                    !found
                        && entry.header().entry_type().is_file()
                        && entry.size() > 0
                        && entry.size() <= MAX_EXE,
                    "invalid executable entry"
                );
                io::copy(&mut entry, &mut output)?;
                found = true;
            }
        }
        ensure!(found, "archive has no owlagent executable");
        output.set_permissions(fs::Permissions::from_mode(0o755))?;
    }
    #[cfg(windows)]
    {
        let mut archive = zip::ZipArchive::new(archive)?;
        let mut exe = archive.by_name("owlagent.exe")?;
        ensure!(
            exe.is_file() && !exe.is_symlink() && exe.size() > 0 && exe.size() <= MAX_EXE,
            "invalid executable entry"
        );
        io::copy(&mut exe, &mut output)?;
    }
    #[cfg(not(any(unix, windows)))]
    anyhow::bail!("unsupported application target");
    output.sync_all()?;
    drop(output);
    named.persist_noclobber(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{Distribution, STANDARD, Version, Watermark, check_floor, parse_tag};
    use base64::Engine as _;
    use ring::{
        rand::SystemRandom,
        signature::{Ed25519KeyPair, KeyPair as _},
    };
    use serde_json::json;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn a_newer_verified_floor_invalidates_a_staged_release_before_replacement() {
        let directory = tempfile::tempdir().unwrap();
        let watermark = directory.path().join("high-water.json");
        let mark = Watermark {
            version: Version::new(2, 0, 0),
            manifest_sha256: "a".repeat(64),
        };
        super::super::write_json(&watermark, &mark).unwrap();
        assert!(
            super::replacement_guard(&watermark, &Version::new(1, 0, 0))
                .await
                .is_err()
        );
        assert!(
            super::replacement_guard(&watermark, &mark.version)
                .await
                .is_ok()
        );
    }

    #[test]
    fn only_the_exact_signed_manifest_for_the_selected_tag_is_accepted() {
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).unwrap();
        let key = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).unwrap();
        let dist = Distribution::new(
            "http://127.0.0.1/",
            "http://127.0.0.1/",
            "http://127.0.0.1/",
            [(
                "fixture".into(),
                key.public_key().as_ref().try_into().unwrap(),
            )]
            .into(),
        )
        .unwrap();
        let raw = serde_json::to_vec(
            &json!({"schema":1,"product":"owlagent","tag":"v1.2.3","version":"1.2.3",
            "protocol_version":1,"min_auto_upgrade_from":"1.0.0","breaking":false,"targets":[]}),
        )
        .unwrap();
        let signatures = |key_id: &str| {
            serde_json::to_vec(&json!({"schema":1,"signatures":[{"key_id":key_id,
            "sig_b64":STANDARD.encode(key.sign(&raw).as_ref())}]}))
            .unwrap()
        };
        let sig = signatures("fixture");
        assert!(dist.verify(&raw, &sig, "v1.2.3", None).is_ok());
        assert!(dist.verify(&raw, &sig, "v1.2.4", None).is_err());
        assert!(
            dist.verify(&raw, &sig, "v1.2.3", Some(&hex::encode([0; 32])))
                .is_err()
        );
        assert!(
            dist.verify(&raw, &signatures("unknown"), "v1.2.3", None)
                .is_err()
        );
        let mut changed = raw;
        changed.push(b'\n');
        assert!(dist.verify(&changed, &sig, "v1.2.3", None).is_err());
    }

    #[test]
    fn release_tags_use_canonical_semver() {
        assert_eq!(parse_tag("v1.2.3-rc.1").unwrap().to_string(), "1.2.3-rc.1");
        for invalid in [
            "1.2.3",
            "app-v1.2.3",
            "v../1.2.3",
            "v1.2.3+metadata",
            "v01.2.3",
            "v1.2.3-rc.01",
            "v0.0.0-dev",
        ] {
            assert!(parse_tag(invalid).is_err());
        }
    }

    #[tokio::test]
    async fn github_latest_requires_the_manifest_asset_and_orders_stable_versions() {
        let releases = json!([
            {"tag_name":"v0.3.0", "draft":false, "prerelease":false, "assets":[]},
            {"tag_name":"v0.4.0", "draft":false, "prerelease":false,
                "assets":[{"name":"release-manifest.json"}]},
            {"tag_name":"v9.0.0", "draft":false, "prerelease":false,
                "assets":[{"name":"SHA256SUMS"}]},
            {"tag_name":"v0.5.0-rc.1", "draft":false, "prerelease":false,
                "assets":[{"name":"release-manifest.json"}]},
            {"tag_name":"v0.6.0", "draft":true, "prerelease":false,
                "assets":[{"name":"release-manifest.json"}]},
            {"tag_name":"v0.2.0", "draft":false, "prerelease":false,
                "assets":[{"name":"release-manifest.json"}]}
        ]);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let app = axum::Router::new().route(
            "/",
            axum::routing::get(move || async { axum::Json(releases) }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let distribution = Distribution::new(&url, &url, &url, BTreeMap::new()).unwrap();
        assert_eq!(distribution.github_latest().await.unwrap(), "v0.4.0");
        task.abort();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn python_release_bundle_verifies_with_native_distribution() {
        use std::{fs, path::Path, process::Command};

        let dir = tempfile::tempdir().unwrap();
        let script =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/build_app_manifest.py");
        let run = |args: &[&str]| {
            let output = Command::new("python3")
                .arg(&script)
                .args(args)
                .current_dir(dir.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        };
        run(&[
            "keygen",
            "--key-id",
            "fixture",
            "--signing-key",
            "key.pem",
            "--public-keys",
            "keys.json",
        ]);
        for target in [
            "x86_64-unknown-linux-gnu",
            "aarch64-unknown-linux-gnu",
            "x86_64-apple-darwin",
            "aarch64-apple-darwin",
            "x86_64-pc-windows-msvc",
            "aarch64-pc-windows-msvc",
        ] {
            let suffixes: &[&str] = if target.ends_with("windows-msvc") {
                &["zip"]
            } else {
                &["tar.gz", "tar.zst"]
            };
            for suffix in suffixes {
                let name = format!("owlagent-1.2.3-{target}.{suffix}");
                fs::write(dir.path().join(&name), name.as_bytes()).unwrap();
            }
        }
        run(&[
            "build",
            "--dir",
            ".",
            "--tag",
            "v1.2.3",
            "--key-id",
            "fixture",
            "--signing-key",
            "key.pem",
            "--public-keys",
            "keys.json",
        ]);
        let read = |name| fs::read(dir.path().join(name)).unwrap();
        let keys: std::collections::BTreeMap<String, String> =
            serde_json::from_slice(&read("keys.json")).unwrap();
        let dist = Distribution::new(
            "http://127.0.0.1/",
            "http://127.0.0.1/",
            "http://127.0.0.1/",
            keys.into_iter()
                .map(|(id, bytes)| (id, hex::decode(bytes).unwrap().try_into().unwrap()))
                .collect(),
        )
        .unwrap();
        let raw = read("release-manifest.json");
        let sig = read("release-manifest.sig");
        let pointer = String::from_utf8(read("latest")).unwrap();
        let (tag, digest) = pointer.trim_end().split_once(' ').unwrap();
        let (manifest, _) = dist.verify(&raw, &sig, tag, Some(digest)).unwrap();
        assert_eq!(manifest.protocol_version, owlagent_protocol::VERSION);
        assert_eq!(manifest.targets.len(), 6);
        assert!(
            dist.verify(&[raw, vec![b'\n']].concat(), &sig, tag, None)
                .is_err()
        );
    }

    #[test]
    fn the_stable_high_water_mark_applies_to_every_origin() {
        let installed = Version::parse("1.1.0").unwrap();
        let known = Watermark {
            version: Version::parse("1.3.0").unwrap(),
            manifest_sha256: "recorded".into(),
        };
        for stale in ["1.0.99", "1.2.0", "1.3.0-rc.1"] {
            assert!(
                check_floor(
                    &Version::parse(stale).unwrap(),
                    "recorded",
                    &installed,
                    Some(&known)
                )
                .is_err()
            );
        }
        assert!(check_floor(&known.version, "different", &installed, Some(&known)).is_err());
        assert!(!check_floor(&known.version, "recorded", &installed, Some(&known)).unwrap());
        assert!(
            !check_floor(
                &Version::parse("1.4.0-rc.1").unwrap(),
                "new",
                &installed,
                Some(&known)
            )
            .unwrap()
        );
        assert!(
            check_floor(
                &Version::parse("1.4.0").unwrap(),
                "new",
                &installed,
                Some(&known)
            )
            .unwrap()
        );
        let installed_rc = Version::parse("2.0.0-rc.1").unwrap();
        assert!(check_floor(&known.version, "recorded", &installed_rc, None).is_err());
    }
}
