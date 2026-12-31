//! Embed the ordered application schema without a separate SQL runtime.
mod build_webui;
use sha2::{Digest, Sha256};
use std::{env, fmt::Write, fs, path::PathBuf};
use time::{Date, Month, Time};

fn version(name: &str) -> Option<i64> {
    let (stamp, slug) = name.strip_suffix(".sql")?.split_once('_')?;
    if stamp.len() != 14
        || !stamp.bytes().all(|b| b.is_ascii_digit())
        || !slug.as_bytes().first()?.is_ascii_lowercase()
        || slug.split('_').any(|word| {
            word.is_empty()
                || !word
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        })
    {
        return None;
    }
    let year = stamp[..4].parse().ok()?;
    if year == 0 {
        return None;
    }
    let month = Month::try_from(stamp[4..6].parse::<u8>().ok()?).ok()?;
    Date::from_calendar_date(year, month, stamp[6..8].parse().ok()?).ok()?;
    Time::from_hms(
        stamp[8..10].parse().ok()?,
        stamp[10..12].parse().ok()?,
        stamp[12..].parse().ok()?,
    )
    .ok()?;
    stamp.parse().ok()
}

fn main() -> std::io::Result<()> {
    build_webui::prepare()?;
    println!("cargo:rerun-if-changed=migrations");
    println!(
        "cargo:rustc-env=OWLAGENT_TARGET={}",
        env::var("TARGET").unwrap()
    );
    let mut paths = fs::read_dir("migrations")?
        .map(|entry| entry.map(|e| e.path()))
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    let mut source = String::from("pub const MIGRATIONS: &[Migration] = &[\n");
    let mut previous = 0;
    for path in paths {
        let name = path
            .file_name()
            .unwrap()
            .to_str()
            .expect("UTF-8 migration name");
        if name == "baseline-manifest.json" {
            continue;
        }
        assert!(
            path.symlink_metadata()?.is_file(),
            "not a regular file: {name}"
        );
        let v = version(name)
            .unwrap_or_else(|| panic!("expected YYYYMMDDHHMMSS_<snake_case>.sql: {name}"));
        assert!(v > previous, "duplicate migration timestamp: {name}");
        previous = v;
        let checksum = hex::encode(Sha256::digest(fs::read(&path)?));
        let literal = format!(
            "{}_{:03}_{:03}_{:03}_{:03}",
            v / 1_000_000_000_000,
            v / 1_000_000_000 % 1000,
            v / 1_000_000 % 1000,
            v / 1000 % 1000,
            v % 1000
        );
        writeln!(source,r#"Migration {{ version: {literal}, name: "{name}", checksum: "{checksum}", sql: include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/migrations/{name}")) }},"#).unwrap();
    }
    assert!(previous > 0, "missing migration baseline");
    source.push_str("];\n");
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("migrations.rs"),
        source,
    )
}
