use owlagent_protocol::Thread;
use std::{fs, path::Path};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Commands,
    Threads,
    Projects,
    Models,
    AcpModels,
    Agents,
    Mcp,
    Environments,
    Files,
    Accounts,
}
impl Kind {
    pub fn title(self) -> &'static str {
        match self {
            Self::Commands => "Commands",
            Self::Threads => "Switch thread",
            Self::Projects => "Switch project",
            Self::Models | Self::AcpModels => "Model",
            Self::Agents => "Agent",
            Self::Mcp => "MCP servers",
            Self::Environments => "Environment",
            Self::Files => "Workspace files",
            Self::Accounts => "Accounts",
        }
    }
}
pub const COMMANDS: &[(&str, &str)] = &[
    ("new", "New thread"),
    ("btw", "Open side chat or start a fresh side question"),
    (
        "goal",
        "Stage Goal mode (/goal inspect, edit, quiet, cancel)",
    ),
    ("worktree", "Stage Worktree mode"),
    ("normal", "Stage Normal mode"),
    ("retry", "Retry the last undispatched prompt"),
    ("read", "Mark the current thread read"),
    ("unread", "Mark the current thread unread"),
    ("threads", "Switch thread"),
    ("projects", "Switch project"),
    ("model", "Choose model"),
    ("thinking", "Inspect or change the Thread thinking level"),
    ("fast", "Inspect or change the Thread fast mode"),
    ("pro", "Inspect or change the Thread reasoning mode"),
    ("agent", "Choose agent"),
    ("mcp", "Manage MCP servers"),
    ("env", "Environment"),
    ("auth", "Accounts"),
    ("fork", "Fork thread"),
    ("clear", "Clear context"),
    ("compact", "Compact context with optional instructions"),
    ("context", "Inspect selected context usage"),
    ("webui", "Open WebUI"),
    ("attach", "Attach a local file"),
    ("mouse", "Set mouse capture on or off"),
    ("notes", "Thread work notes"),
    ("status", "Daemon and Thread status"),
    ("executions", "Pending executions"),
    ("usage", "Recent Run usage"),
    ("ps", "Active Runs and executions"),
    (
        "rejoin",
        "Rejoin a replaced draft and preserve a private recovery copy",
    ),
    ("quit", "Exit"),
];

pub fn title(thread: &Thread) -> &str {
    thread
        .title
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(thread.latest_input_excerpt.as_deref())
        .unwrap_or("New thread")
}
#[derive(Clone)]
pub struct Entry {
    pub id: String,
    pub label: String,
    pub detail: String,
}
impl Entry {
    pub fn plain(id: &str) -> Self {
        Self {
            id: id.into(),
            label: id.into(),
            detail: String::new(),
        }
    }
}

pub struct Picker {
    pub kind: Kind,
    pub inline: bool,
    pub query: String,
    pub selected: usize,
    entries: Vec<Entry>,
    pub matches: Vec<usize>,
}
impl Picker {
    pub fn new(kind: Kind, entries: Vec<Entry>, inline: bool) -> Self {
        let mut p = Self {
            kind,
            entries,
            query: String::new(),
            selected: 0,
            inline,
            matches: vec![],
        };
        p.search(String::new());
        p
    }
    pub fn replace(&mut self, entries: Vec<Entry>) {
        self.entries = entries;
        self.search(self.query.clone());
    }
    pub fn search(&mut self, query: String) {
        let needle = query.to_lowercase();
        let mut found: Vec<_> = self
            .entries
            .iter()
            .enumerate()
            .filter_map(|(i, e)| {
                if needle.is_empty() {
                    return Some((0, i));
                }
                let name = format!("{} {} {}", e.label, e.detail, e.id).to_lowercase();
                score(&name, &needle).map(|n| (n, i))
            })
            .collect();
        found.sort_unstable();
        self.matches = found.into_iter().map(|(_, i)| i).collect();
        self.query = query;
        self.selected = 0;
    }
    pub fn step(&mut self, down: bool) {
        let count = self.matches.len().max(1);
        self.selected = (self.selected + if down { 1 } else { count - 1 }) % count;
    }
    pub fn at(&self, index: usize) -> Option<&Entry> {
        self.matches.get(index).map(|i| &self.entries[*i])
    }
}
fn score(name: &str, needle: &str) -> Option<usize> {
    let mut pos = 0;
    let mut gaps = 0;
    for c in needle.chars() {
        let gap = name[pos..].find(c)?;
        gaps += gap * if pos == 0 { 1 } else { 4 };
        pos += gap + c.len_utf8();
    }
    Some(gaps)
}

// No symlink traversal. Bound total entries (including ignored names), not just matches.
pub fn files(root: &Path) -> Vec<Entry> {
    let mut stack = vec![root.to_path_buf()];
    let mut out = vec![];
    let mut left = 10_000;
    while let Some(dir) = stack.pop() {
        let Ok(items) = fs::read_dir(dir) else {
            continue;
        };
        for entry in items.flatten() {
            if left == 0 {
                return out;
            }
            left -= 1;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.')
                || matches!(&*name, "node_modules" | "target" | "dist" | "__pycache__")
            {
                continue;
            }
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                stack.push(entry.path());
            } else if kind.is_file()
                && let Ok(path) = entry.path().strip_prefix(root)
            {
                out.push(Entry::plain(&path.to_string_lossy()));
            }
        }
    }
    out.sort_unstable_by(|a, b| a.id.cmp(&b.id));
    out
}

#[test]
fn fuzzy_matches_keep_contiguous_names_first_and_wrap() {
    let mut p = Picker::new(
        Kind::Files,
        ["a/b/c", "abC", "ax", "测试文件"].map(Entry::plain).into(),
        false,
    );
    p.search("abc".into());
    assert_eq!(p.at(0).unwrap().id, "abC");
    p.step(false);
    assert_eq!(p.selected, 1);
    p.search("测件".into());
    assert_eq!(p.at(0).unwrap().id, "测试文件");
}
