//! Target-native lexical paths, independent of the host's native path parser.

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

    pub(crate) fn operand_is_anchored(self, value: &str) -> bool {
        match self {
            Self::Posix => value.starts_with('/'),
            Self::Windows => {
                value.starts_with(['/', '\\'])
                    || matches!(value.as_bytes(), [drive, b':', ..] if drive.is_ascii_alphabetic())
            }
        }
    }

    pub(crate) fn relative(self, value: &str) -> Result<String> {
        if value.is_empty() || self.operand_is_anchored(value) {
            return Err(EnvironmentError::InvalidPath);
        }
        let parts = segments(self, value)?;
        Ok(if parts.is_empty() {
            ".".into()
        } else {
            parts.join("/")
        })
    }

    pub(crate) fn file_operand(self, value: &str) -> Result<()> {
        let final_part = value
            .rsplit(|c| self.separates(c))
            .next()
            .unwrap_or_default();
        if matches!(final_part, "" | "." | "..") {
            return Err(EnvironmentError::InvalidPath);
        }
        Ok(())
    }

    pub(crate) fn ends_in_dot_segment(self, value: &str) -> bool {
        matches!(
            value
                .trim_end_matches(|c| self.separates(c))
                .rsplit(|c| self.separates(c))
                .next(),
            Some("." | ".."),
        )
    }

    fn separates(self, c: char) -> bool {
        c == '/' || (self == Self::Windows && c == '\\')
    }

    pub(crate) fn key(self, component: &str) -> String {
        match self {
            Self::Posix => component.to_owned(),
            Self::Windows => component
                .chars()
                .map(|c| {
                    let mut upper = c.to_uppercase();
                    let first = upper.next().unwrap_or(c);
                    if upper.next().is_none() { first } else { c }
                })
                .collect(),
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
    directory_required: bool,
}

impl PartialEq for AbsolutePath {
    fn eq(&self, other: &Self) -> bool {
        self.anchor_key == other.anchor_key
            && self.keys == other.keys
            && self.directory_required == other.directory_required
    }
}
impl Eq for AbsolutePath {}

impl AbsolutePath {
    pub(crate) fn parse(style: PathStyle, value: &str) -> Result<Self> {
        Self::parse_with(style, value, false)
    }

    pub(crate) fn parse_host(style: PathStyle, value: &str) -> Result<Self> {
        Self::parse_with(style, value, true)
    }

    fn parse_with(style: PathStyle, value: &str, host: bool) -> Result<Self> {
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
                let (share, rest) =
                    rest.split_at(rest.find(|c| style.separates(c)).unwrap_or(rest.len()));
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
            directory_required: false,
        };
        if host {
            path.extend_host(rest)?;
        } else {
            path.extend(segments(style, rest)?);
        }
        Ok(path)
    }

    pub(crate) const fn style(&self) -> PathStyle {
        match self.anchor {
            Anchor::Posix => PathStyle::Posix,
            Anchor::Drive(_) | Anchor::Unc(_, _) => PathStyle::Windows,
        }
    }

    pub(crate) fn join(&self, relative: &str) -> Result<Self> {
        if relative.is_empty() || self.style().operand_is_anchored(relative) {
            return Err(EnvironmentError::InvalidPath);
        }
        let mut next = self.clone();
        next.extend(segments(self.style(), relative)?);
        Ok(next)
    }

    pub(crate) fn join_host(&self, relative: &str) -> Result<Self> {
        if relative.is_empty() || self.style().operand_is_anchored(relative) {
            return Err(EnvironmentError::InvalidPath);
        }
        let mut path = self.clone();
        path.extend_host(relative)?;
        Ok(path)
    }

    fn extend_host(&mut self, operand: &str) -> Result<()> {
        let style = self.style();
        self.directory_required = operand.ends_with(|c| style.separates(c))
            || operand.rsplit(|c| style.separates(c)).next() == Some(".");
        for part in operand.split(|c| style.separates(c)) {
            match part {
                "" | "." => (),
                ".." => self.extend([part]),
                part => {
                    style.component(part)?;
                    self.extend([part]);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn directory_required(&self) -> bool {
        self.directory_required
    }

    pub(crate) fn is_root(&self) -> bool {
        self.segments.is_empty()
    }

    pub(crate) fn join_component(&self, name: &str) -> Result<Self> {
        self.style().component(name)?;
        let mut path = self.clone();
        path.extend([name]);
        Ok(path)
    }

    pub(crate) fn suffix(&self, root: &Self) -> Option<&[String]> {
        (self.anchor_key == root.anchor_key && self.keys.starts_with(&root.keys))
            .then(|| &self.segments[root.keys.len()..])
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
            Anchor::Drive(drive) => write!(f, "{drive}:/")?,
            Anchor::Unc(server, share) => {
                write!(f, "//{server}/{share}")?;
                if !self.segments.is_empty() {
                    f.write_str("/")?;
                }
            }
        }
        f.write_str(&self.segments.join("/"))?;
        if self.directory_required && (!self.is_root() || matches!(self.anchor, Anchor::Unc(..))) {
            f.write_str("/")?;
        }
        Ok(())
    }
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
        assert_eq!(
            Path::parse(Windows, r"c:\Work\App").unwrap().to_string(),
            "c:/Work/App"
        );
        assert_eq!(
            Path::parse(Windows, r"\\Server\Share\App")
                .unwrap()
                .to_string(),
            "//Server/Share/App"
        );
        assert_eq!(
            app.join(r"C:folder").unwrap().to_string(),
            "/work/app/C:folder"
        );
        assert_eq!(app.join(r"\name").unwrap().to_string(), r"/work/app/\name");
        assert_ne!(
            Path::parse(Windows, "C:/Straße").unwrap(),
            Path::parse(Windows, "C:/STRASSE").unwrap()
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

#[cfg(test)]
#[test]
fn host_windows_paths_preserve_drive_anchors_and_reject_ambiguous_file_operands() {
    let style = PathStyle::Windows;
    let cwd = AbsolutePath::parse(style, r"C:\work\cwd").unwrap();
    assert_eq!(
        cwd.join_host(r"..\file").unwrap().to_string(),
        "C:/work/cwd/../file"
    );
    assert_eq!(
        AbsolutePath::parse_host(style, r"D:\elsewhere\..\file")
            .unwrap()
            .to_string(),
        "D:/elsewhere/../file"
    );
    assert!(AbsolutePath::parse_host(style, r"D:file").is_err());
    assert_eq!(
        AbsolutePath::parse_host(style, r"D:\..\file")
            .unwrap()
            .to_string(),
        "D:/../file"
    );
    let directory = cwd.join_host(r"..\folder\").unwrap();
    assert_eq!(directory.to_string(), "C:/work/cwd/../folder/");
    assert!(directory.directory_required());
    assert!(!cwd.join_host(r"..\folder").unwrap().directory_required());
    assert!(style.file_operand(r"D:\file\.").is_err());
    assert!(style.file_operand("D:/file/").is_err());
}

#[cfg(test)]
#[test]
fn windows_host_unc_share_root_round_trips_directory_intent() {
    let style = PathStyle::Windows;
    let root = AbsolutePath::parse(style, r"\\server\share").unwrap();
    let dotted = root.join_host(".").unwrap();
    assert_eq!(dotted.to_string(), "//server/share/");
    assert_eq!(
        AbsolutePath::parse_host(style, &dotted.to_string()).unwrap(),
        dotted
    );
    assert_eq!(
        AbsolutePath::parse_host(style, r"\\server\share\.").unwrap(),
        dotted
    );
    assert_ne!(
        AbsolutePath::parse_host(style, r"\\server\share").unwrap(),
        dotted
    );
}
