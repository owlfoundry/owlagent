//! Stage only verified files. The public URL is the uncompressed name.
use flate2::{Compression, write::GzEncoder};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    env, fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
struct Manifest {
    entry: String,
    entry_js_gzip_bytes: usize,
    total_stored_bytes: usize,
    files: Vec<Asset>,
}
#[derive(Deserialize)]
struct Asset {
    path: String,
    sha256: String,
    etag: String,
}

fn collect(root: &Path, dir: &Path, files: &mut BTreeSet<String>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            collect(root, &entry.path(), files)?;
        } else {
            assert!(entry.file_type()?.is_file(), "unexpected WebUI file");
            let path = entry.path();
            let name = path
                .strip_prefix(root)
                .unwrap()
                .to_str()
                .unwrap()
                .replace('\\', "/");
            assert!(
                name.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_./-".contains(&b))
                    && files.insert(name),
                "unexpected WebUI path"
            );
        }
    }
    Ok(())
}

fn verify(dist: &Path, bytes: &[u8]) -> io::Result<Vec<(String, Vec<u8>)>> {
    let manifest: Manifest = serde_json::from_slice(bytes)?;
    let mut files = BTreeSet::new();
    collect(dist, dist, &mut files)?;
    files.remove("webui-manifest.json");
    let mut assets = Vec::new();
    let mut total = 0;
    let mut entry_found = false;
    for Asset { path, sha256, etag } in manifest.files {
        assert!(
            files.remove(&path),
            "missing or repeated WebUI file: {path}"
        );
        let url = path.strip_suffix(".br").unwrap_or(&path);
        assert!(
            matches!(
                (url.rsplit_once('.').map(|(_, ext)| ext), url == path),
                (Some("png"), true) | (Some("js" | "css" | "html" | "webmanifest"), false)
            ),
            "unexpected WebUI encoding: {path}"
        );
        let data = fs::read(dist.join(&path))?;
        total += data.len();
        assert!(total <= 5 * 1024 * 1024, "embedded WebUI exceeds 5 MiB");
        assert_eq!(
            hex::encode(Sha256::digest(&data)),
            sha256,
            "invalid digest: {path}"
        );
        assert_eq!(etag, format!("W/\"{sha256}\""));
        if url == "index.html" {
            let mut html = String::new();
            brotli_decompressor::Decompressor::new(data.as_slice(), 4096)
                .take(1024 * 1024)
                .read_to_string(&mut html)?;
            let mut scripts = html.split("<script ").skip(1);
            let entry = scripts
                .next()
                .and_then(|script| script.split_once("src=\"/"))
                .and_then(|(_, src)| src.split_once('"'));
            assert_eq!(
                entry.map(|(path, _)| path),
                Some(manifest.entry.as_str()),
                "manifest entry does not match index.html"
            );
            assert!(
                scripts.next().is_none(),
                "unexpected additional WebUI entry"
            );
        }
        if url == manifest.entry {
            assert!(url.starts_with("assets/index-") && url.strip_suffix(".js").is_some());
            let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
            let size = io::copy(
                &mut brotli_decompressor::Decompressor::new(data.as_slice(), 4096)
                    .take(32 * 1024 * 1024),
                &mut gzip,
            )?;
            assert!(
                size < 32 * 1024 * 1024
                    && gzip.finish()?.len() < 350 * 1024
                    && (1..350 * 1024).contains(&manifest.entry_js_gzip_bytes),
                "initial WebUI JS exceeds budget"
            );
            entry_found = true;
        }
        assets.push((path, data));
    }
    assert!(
        files.is_empty() && entry_found,
        "unexpected WebUI files or missing entry: {files:?}"
    );
    for name in [
        "index.html.br",
        "sw.js.br",
        "dictation-recorder.js.br",
        "manifest.webmanifest.br",
        "icons/icon-192.png",
        "icons/icon-512.png",
    ] {
        assert!(
            assets.iter().any(|(path, _)| path == name),
            "missing {name}"
        );
    }
    assert_eq!(total, manifest.total_stored_bytes);
    Ok(assets)
}

fn stub(root: &Path) -> io::Result<Vec<(String, Vec<u8>)>> {
    println!("cargo:rerun-if-changed=../../frontend/webui/public");
    let mut assets = vec![
        ("index.html".to_owned(),br#"<!doctype html><meta charset=utf-8><title>OwlAgent</title><script src="/assets/index-dev.js"></script><p>Rust development build. Run make app-webui-build and rebuild OwlAgent to open the WebUI.</p>"#.to_vec()),
        ("assets/index-dev.js".to_owned(),b"history.replaceState(null,'',location.pathname+location.search)".to_vec()),
    ];
    let public = root.join("public");
    let mut files = BTreeSet::new();
    collect(&public, &public, &mut files)?;
    for path in files {
        assets.push((path.clone(), fs::read(public.join(path))?));
    }
    for (name, data) in &mut assets {
        if name.strip_suffix(".png").is_none() {
            let mut compressed = Vec::new();
            brotli::CompressorWriter::new(&mut compressed, 4096, 6, 22).write_all(data)?;
            *data = compressed;
            name.push_str(".br");
        }
    }
    Ok(assets)
}

pub fn prepare() -> io::Result<()> {
    println!("cargo:rerun-if-env-changed=OWLAGENT_REQUIRE_WEBUI_DIST");
    let root = Path::new("../../frontend/webui");
    let dist = root.join("dist");
    let manifest = dist.join("webui-manifest.json");
    let assets = if manifest.try_exists()? {
        println!("cargo:rerun-if-changed=../../frontend/webui/dist");
        verify(&dist, &fs::read(manifest)?)?
    } else {
        println!("cargo:rerun-if-changed=../../frontend/webui/dist/webui-manifest.json");
        assert!(
            env::var("OWLAGENT_REQUIRE_WEBUI_DIST").as_deref() != Ok("1"),
            "Missing WebUI distribution. Run make app-webui-build."
        );
        stub(root)?
    };
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("webui");
    if out.exists() {
        fs::remove_dir_all(&out)?;
    }
    for (name, bytes) in assets {
        let target = out.join(name);
        fs::create_dir_all(target.parent().unwrap())?;
        fs::write(target, bytes)?;
    }
    // Generate a Rust string literal, including Windows path escapes. This avoids
    // rust-embed's interpolation dependency on the MPL-licensed option-ext.
    let folder = out.to_str().expect("UTF-8 OUT_DIR").escape_debug();
    fs::write(
        out.with_extension("rs"),
        format!("#[derive(RustEmbed)]\n#[folder = \"{folder}\"]\nstruct WebUi;\n"),
    )
}
