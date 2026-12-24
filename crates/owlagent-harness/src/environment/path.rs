//! Lexical routing paths, independent of the host's native path parser.

use std::fmt;

use serde::{Deserialize, Serialize};

use super::{EnvironmentError, Result};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PathStyle {
    Posix,
    Windows,
}

impl PathStyle {
    pub const NATIVE: Self = if cfg!(windows) {
        Self::Windows
    } else {
        Self::Posix
    };

    const fn separator(self) -> char {
        match self {
            Self::Posix => '/',
            Self::Windows => '\\',
        }
    }

    fn separates(self, c: char) -> bool {
        c == '/' || (self == Self::Windows && c == '\\')
    }

    pub(crate) fn key(self, component: &str) -> String {
        match self {
            Self::Posix => component.to_owned(),
            Self::Windows => component.to_uppercase(),
        }
    }

    pub(crate) fn component(self, name: &str) -> Result<()> {
        if name.is_empty()
            || name == "."
            || name == ".."
            || name.contains('\0')
            || name.chars().any(|c| self.separates(c))
            || (self == Self::Windows && !windows_component(name))
        {
            return Err(EnvironmentError::InvalidPath);
        }
        Ok(())
    }
}

fn windows_component(name: &str) -> bool {
    if name.ends_with(['.', ' ']) || name.chars().any(|c| c < ' ' || "<>:\"|?*".contains(c)) {
        return false;
    }
    let stem = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    !matches!(
        stem.as_str(),
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
    ) && !stem
        .strip_prefix("COM")
        .or_else(|| stem.strip_prefix("LPT"))
        .is_some_and(|n| {
            matches!(
                n,
                "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

#[derive(Clone, Debug)]
enum Anchor {
    Posix,
    Drive(char),
    Unc(String, String),
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum AnchorKey {
    Posix,
    Drive(char),
    Unc(String, String),
}

#[derive(Clone, Debug)]
pub(crate) struct AbsolutePath {
    anchor: Anchor,
    anchor_key: AnchorKey,
    segments: Vec<String>,
    keys: Vec<String>,
}

impl PartialEq for AbsolutePath {
    fn eq(&self, other: &Self) -> bool {
        self.anchor_key == other.anchor_key && self.keys == other.keys
    }
}
impl Eq for AbsolutePath {}

impl AbsolutePath {
    pub(crate) fn parse(style: PathStyle, value: &str) -> Result<Self> {
        let (anchor, rest) = match (style, value.as_bytes()) {
            (PathStyle::Posix, [b'/', ..]) => (Anchor::Posix, value),
            (PathStyle::Windows, [drive, b':', b'/' | b'\\', ..])
                if drive.is_ascii_alphabetic() =>
            {
                (Anchor::Drive(char::from(*drive)), &value[2..])
            }
            (PathStyle::Windows, [b'/' | b'\\', b'/' | b'\\', ..]) => {
                let (server, rest) = value[2..]
                    .split_once(|c| style.separates(c))
                    .ok_or(EnvironmentError::InvalidPath)?;
                let rest = rest.trim_start_matches(|c| style.separates(c));
                let (share, rest) = rest
                    .split_once(|c| style.separates(c))
                    .unwrap_or((rest, ""));
                style.component(server)?;
                style.component(share)?;
                (Anchor::Unc(server.into(), share.into()), rest)
            }
            _ => return Err(EnvironmentError::InvalidPath),
        };
        let anchor_key = match &anchor {
            Anchor::Posix => AnchorKey::Posix,
            Anchor::Drive(drive) => AnchorKey::Drive(drive.to_ascii_uppercase()),
            Anchor::Unc(server, share) => AnchorKey::Unc(style.key(server), style.key(share)),
        };
        let mut path = Self {
            anchor,
            anchor_key,
            segments: Vec::new(),
            keys: Vec::new(),
        };
        path.extend(segments(style, rest)?);
        Ok(path)
    }

    pub(crate) const fn style(&self) -> PathStyle {
        match self.anchor {
            Anchor::Posix => PathStyle::Posix,
            Anchor::Drive(_) | Anchor::Unc(_, _) => PathStyle::Windows,
        }
    }

    pub(crate) fn join(&self, relative: &str) -> Result<Self> {
        if relative.is_empty() || has_anchor(relative) {
            return Err(EnvironmentError::InvalidPath);
        }
        let mut next = self.clone();
        next.extend(segments(self.style(), relative)?);
        Ok(next)
    }

    pub(crate) fn append(&self, suffix: &[String]) -> Result<Self> {
        let mut path = self.clone();
        for name in suffix {
            self.style().component(name)?;
        }
        path.extend(suffix.iter().map(String::as_str));
        Ok(path)
    }

    pub(crate) fn suffix(&self, root: &Self) -> Option<&[String]> {
        (self.anchor_key == root.anchor_key && self.keys.starts_with(&root.keys))
            .then(|| &self.segments[root.keys.len()..])
    }

    pub(crate) fn depth(&self) -> usize {
        self.segments.len()
    }

    pub(crate) fn canonical(&self) -> String {
        self.style().key(&self.to_string())
    }

    fn extend<'a>(&mut self, names: impl IntoIterator<Item = &'a str>) {
        for name in names {
            self.keys.push(self.style().key(name));
            self.segments.push(name.to_owned());
        }
    }
}

impl fmt::Display for AbsolutePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.anchor {
            Anchor::Posix => f.write_str("/")?,
            Anchor::Drive(drive) => write!(f, "{drive}:\\")?,
            Anchor::Unc(server, share) => write!(f, "\\\\{server}\\{share}\\")?,
        }
        let mut parts = self.segments.iter();
        if let Some(first) = parts.next() {
            f.write_str(first)?;
            for name in parts {
                write!(f, "{}{name}", self.style().separator())?;
            }
        }
        Ok(())
    }
}

pub(crate) fn has_anchor(value: &str) -> bool {
    value.starts_with(['/', '\\'])
        || matches!(value.as_bytes(), [b, b':', ..] if b.is_ascii_alphabetic())
}

fn segments(style: PathStyle, value: &str) -> Result<Vec<&str>> {
    let parts: Vec<_> = value
        .split(|c| style.separates(c))
        .filter(|s| !s.is_empty() && *s != ".")
        .collect();
    for part in &parts {
        style.component(part)?;
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::{
        AbsolutePath as Path,
        PathStyle::{Posix, Windows},
    };

    #[test]
    fn routing_paths_are_independent_of_host_os() {
        assert_eq!(
            Path::parse(Windows, "c:/Work//./App/").unwrap(),
            Path::parse(Windows, r"C:\work\app").unwrap()
        );
        assert_eq!(
            Path::parse(Windows, "//Server//Share/App").unwrap(),
            Path::parse(Windows, r"\\SERVER\SHARE\app").unwrap()
        );
        let app = Path::parse(Posix, "/work/app").unwrap();
        assert!(
            Path::parse(Posix, "/work/app2")
                .unwrap()
                .suffix(&app)
                .is_none()
        );
        assert!(
            Path::parse(Posix, "/work/App")
                .unwrap()
                .suffix(&app)
                .is_none()
        );
        assert_eq!(
            app.join("./src//main").unwrap().to_string(),
            "/work/app/src/main"
        );
        for value in [
            r"C:work",
            r"C:\..\work",
            r"\\server",
            r"\\?\C:\work",
            r"\\.\COM1",
            "C:/x\0y",
            "C:/foo/NUL.txt",
        ] {
            assert!(Path::parse(Windows, value).is_err(), "{value:?}");
        }
    }
}
