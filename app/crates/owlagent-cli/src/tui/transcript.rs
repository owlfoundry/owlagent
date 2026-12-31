use anyhow::{Result, ensure};
use owlagent::stream_protocol::display::{
    Item, ItemKind, ItemList, ItemPatch, ItemStatus, ItemValue,
};
use owlagent_protocol::{DisplayCursor, DisplayWindow};
use ratatui::{
    style::{Color, Modifier, Style, Stylize},
    text::{Line, Span},
};
use serde_json::Value;
use std::{borrow::Cow, collections::HashSet};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

#[derive(Default)]
struct Segment {
    id: String,
    mark: u64,
    items: ItemList,
}
#[derive(Default)]
pub struct Transcript {
    segments: Vec<Segment>,
    pub expanded: HashSet<String>,
    pub context: Option<u64>,
    pub scroll: Option<usize>,
    pub unread: bool,
    pub loading: Option<Vec<Delta>>,
    pub before: Option<DisplayCursor>,
    history_revision: u64,
}
pub struct Delta {
    pub id: String,
    pub position: u64,
    pub patch: Option<ItemPatch>,
}
impl Transcript {
    pub fn install(&mut self, window: DisplayWindow, older: bool) -> Result<()> {
        let mut segments = vec![];
        ensure!(
            !older || self.history_revision == window.history_revision,
            "display history changed"
        );
        if self.history_revision != window.history_revision {
            self.expanded.clear();
            self.scroll = None;
            self.unread = false;
        }
        self.history_revision = window.history_revision;
        self.before = window
            .cursor()
            .filter(|c| c.before > 1 && !window.runs.is_empty());
        for run in window.runs.into_iter().rev() {
            let items = run
                .items
                .into_iter()
                .map(serde_json::from_value)
                .collect::<serde_json::Result<_>>()?;
            segments.push(Segment {
                id: run.run_id,
                mark: run.watermark,
                items: ItemList::from_items(items)?,
            });
        }
        if older {
            segments.append(&mut self.segments);
        } else {
            if self.scroll.is_some()
                && let Some(head) = segments.last()
            {
                self.unread |= self
                    .segments
                    .last()
                    .is_none_or(|old| old.id != head.id || old.mark < head.mark);
            }
            self.context = window.context_percent;
        }
        self.segments = segments;
        for delta in self.loading.take().unwrap_or_default() {
            self.apply(delta)?;
        }
        Ok(())
    }
    pub fn apply(&mut self, delta: Delta) -> Result<()> {
        if let Some(queue) = &mut self.loading {
            queue.push(delta);
            return Ok(());
        }
        let index = if let Some(i) = self.segments.iter().position(|s| s.id == delta.id) {
            i
        } else {
            self.segments.push(Segment {
                id: delta.id,
                ..Segment::default()
            });
            self.segments.len() - 1
        };
        let segment = &mut self.segments[index];
        if segment.mark >= delta.position {
            return Ok(());
        }
        ensure!(delta.position == segment.mark + 1, "display position gap");
        if let Some(patch) = delta.patch {
            patch.apply(&mut segment.items)?;
            self.unread |= self.scroll.is_some();
        }
        segment.mark = delta.position;
        Ok(())
    }
    pub fn toggle_latest(&mut self) {
        // Approval successors continue the turn without starting another prompt.
        let mut ids = vec![];
        for segment in self.segments.iter().rev() {
            let mut has_user = false;
            for item in segment
                .items
                .items()
                .iter()
                .filter(|item| item.is_visible())
            {
                has_user |= item.shape.role.as_deref() == Some("user");
                if matches!(
                    item.id.kind,
                    ItemKind::ToolCall | ItemKind::ReasoningMessage
                ) {
                    ids.push(format!("{}:{}", segment.id, item.id.id));
                }
            }
            if has_user {
                break;
            }
        }
        if ids.iter().all(|id| self.expanded.contains(id)) {
            for id in ids {
                self.expanded.remove(&id);
            }
        } else {
            self.expanded.extend(ids);
        }
    }
    pub fn copy(&self) -> Option<String> {
        self.segments.iter().rev().find_map(|s| {
            let text: Vec<_> = s
                .items
                .items()
                .iter()
                .filter(|i| {
                    i.is_visible()
                        && i.id.kind == ItemKind::TextMessage
                        && i.shape.role.as_deref() == Some("assistant")
                })
                .filter_map(|i| inline(i, "content"))
                .collect();
            (!text.is_empty()).then(|| text.join("\n\n"))
        })
    }
    pub fn toggle(&mut self, id: String) {
        if !self.expanded.remove(&id) {
            self.expanded.insert(id);
        }
    }
    pub fn rows(&self, width: usize) -> Vec<Row> {
        let mut rows = vec![];
        for segment in &self.segments {
            let mut items = segment
                .items
                .items()
                .iter()
                .filter(|i| i.is_visible())
                .peekable();
            while let Some(item) = items.next() {
                if exploring(item) {
                    let mut group = vec![item];
                    while items.peek().is_some_and(|item| exploring(item)) {
                        group.push(items.next().unwrap());
                    }
                    let id = format!("{}:exploring:{}", segment.id, item.id.id);
                    let expanded = self.expanded.contains(&id);
                    let paths: HashSet<_> = group
                        .iter()
                        .filter_map(|item| {
                            let args = args_json(item)?;
                            args["path"]
                                .as_str()
                                .or_else(|| args["root"].as_str())
                                .map(str::to_owned)
                        })
                        .collect();
                    let arrow = if expanded { "▾" } else { "▸" };
                    rows.push(Row {
                        line: Line::from(
                            format!(
                                "{arrow} Exploring · {} calls · {} known paths",
                                group.len(),
                                paths.len()
                            )
                            .cyan(),
                        ),
                        fold: Some(id),
                        code: None,
                    });
                    if expanded {
                        for item in group {
                            let id = format!("{}:{}", segment.id, item.id.id);
                            let expanded = self.expanded.contains(&id);
                            fold(&mut rows, item, id, expanded, width);
                        }
                    }
                    continue;
                }
                match item.id.kind {
                    ItemKind::Observation => {
                        if let Some(text) = tool_activity(item) {
                            wrap(&mut rows, vec![text.cyan()], "  ".into(), width);
                        }
                    }
                    ItemKind::TextMessage => {
                        let text = inline(item, "content").unwrap_or_default();
                        if text.is_empty() {
                            continue;
                        }
                        if item.shape.role.as_deref() == Some("user") {
                            user(&mut rows, text, width);
                        } else {
                            gap(&mut rows);
                            markdown(&mut rows, text, width);
                        }
                    }
                    ItemKind::ToolCall | ItemKind::ReasoningMessage => {
                        let id = format!("{}:{}", segment.id, item.id.id);
                        let expanded = self.expanded.contains(&id);
                        fold(&mut rows, item, id, expanded, width);
                    }
                }
            }
        }
        rows
    }
}
fn tool_activity(item: &Item) -> Option<String> {
    let ItemValue::Json(event) = item.data.get("event")? else {
        return None;
    };
    if event["type"] != "CUSTOM" || event["name"] != "owlagent.tool_execution" {
        return None;
    }
    let value = &event["value"];
    if let Some(receipt) = owlagent::stream_protocol::extract_host_tool_receipt(value) {
        return Some(format!(
            "{} · {} · execution_id={} · {}",
            receipt.header, receipt.tool_name, receipt.execution_id, receipt.status
        ));
    }
    value["text"].as_str().map(str::to_owned)
}
fn inline<'a>(item: &'a Item, key: &str) -> Option<&'a str> {
    match item.data.get(key) {
        Some(ItemValue::Inline(text)) => Some(text),
        _ => None,
    }
}
fn gap(rows: &mut Vec<Row>) {
    if rows.last().is_some_and(|r| r.line.width() > 0) {
        rows.push(Row::plain(Line::default()));
    }
}
fn user(rows: &mut Vec<Row>, text: &str, width: usize) {
    gap(rows);
    for line in text.lines() {
        wrap(rows, vec![Span::raw(line.to_owned())], "│ ".blue(), width);
    }
    gap(rows);
}
pub struct Row {
    pub line: Line<'static>,
    pub fold: Option<String>,
    pub code: Option<std::sync::Arc<str>>,
}
impl Row {
    fn plain(line: Line<'static>) -> Self {
        Self {
            line,
            fold: None,
            code: None,
        }
    }
}

pub fn preview(args: &Value) -> String {
    let raw = [
        "command",
        "path",
        "file_path",
        "query",
        "key",
        "url",
        "description",
    ]
    .into_iter()
    .find_map(|k| args[k].as_str())
    .map_or_else(|| args.to_string(), str::to_owned);
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}
fn args_json(item: &Item) -> Option<Value> {
    match item.data.get("args")? {
        ItemValue::Inline(text) => serde_json::from_str(text).ok(),
        ItemValue::Json(value) => Some(value.clone()),
        _ => None,
    }
}

fn exploring(item: &Item) -> bool {
    item.id.kind == ItemKind::ToolCall
        && matches!(
            item.shape.name.as_deref(),
            Some("file_read" | "file_list" | "file_search" | "file_stat")
        )
}

fn patch_rows(rows: &mut Vec<Row>, args: &Value, width: usize) -> bool {
    let (Some(path), Some(old), Some(new)) = (
        args["path"].as_str(),
        args["old"].as_str(),
        args["new"].as_str(),
    ) else {
        return false;
    };
    let diff = similar::TextDiff::configure()
        .timeout(std::time::Duration::from_millis(50))
        .diff_lines(old, new);
    let rendered = diff
        .unified_diff()
        .context_radius(2)
        .header(path, path)
        .to_string();
    let mut lines = rendered.lines();
    for line in lines.by_ref().take(24) {
        let clean: String = line
            .chars()
            .map(|c| if c.is_control() && c != '\t' { ' ' } else { c })
            .collect();
        let clipped = clip(&clean, width.saturating_sub(2));
        let span = if line.starts_with("@@") {
            clipped.cyan()
        } else if line.starts_with('+') {
            clipped.green()
        } else if line.starts_with('-') {
            clipped.red()
        } else {
            clipped.dark_gray()
        };
        rows.push(Row::plain(Line::from(vec!["│ ".dark_gray(), span])));
    }
    if lines.next().is_some() {
        rows.push(Row::plain(Line::from("│ … diff truncated".dark_gray())));
    }
    true
}

fn fold(rows: &mut Vec<Row>, item: &Item, id: String, expanded: bool, width: usize) {
    let patch = (item.shape.name.as_deref() == Some("file_patch"))
        .then(|| args_json(item))
        .flatten()
        .filter(|args| {
            args["old"].is_string() && args["new"].is_string() && args["path"].is_string()
        });
    let expanded = expanded ^ patch.is_some();
    let arrow = if expanded { "▾ " } else { "▸ " };
    let thinking = item.id.kind == ItemKind::ReasoningMessage;
    let mut line = vec![arrow.dark_gray()];
    let args = inline(item, "args").unwrap_or_default();
    let mut show_args = false;
    if thinking {
        line.push("thinking".dark_gray().italic());
    } else {
        let name = item.shape.name.as_deref().unwrap_or("tool");
        line.push(name.to_owned().bold());
        let parsed = args_json(item);
        let details = parsed.as_ref().map_or_else(|| args.to_owned(), preview);
        let room = width.saturating_sub(name.width() + 17);
        show_args = details.width() > room
            || args.contains('\n')
            || parsed
                .as_ref()
                .and_then(Value::as_object)
                .is_some_and(|fields| {
                    fields.len() > 1
                        || fields
                            .values()
                            .any(|v| v.as_str().is_some_and(|s| s.contains('\n')))
                });
        line.push(format!("  {}  ", clip(&details, room)).dark_gray());
        if let (Some(start), Some(end)) = (item.created_at, item.updated_at)
            && end.get() > start.get()
        {
            let ms = end.get() - start.get();
            line.push(format!("{}.{:01}s  ", ms / 1000, ms % 1000 / 100).dark_gray());
        }
        line.push(match item.status {
            ItemStatus::Completed => "✓".green(),
            ItemStatus::Failed => "!".red(),
            ItemStatus::Interrupted => "×".yellow(),
            ItemStatus::Waiting => "!".yellow(),
            ItemStatus::InProgress => "●".cyan(),
        });
    }
    rows.push(Row {
        line: Line::from(line),
        fold: Some(id),
        code: None,
    });
    if expanded {
        if let Some(args) = patch
            && patch_rows(rows, &args, width)
        {
            return;
        }
        'fields: for key in if thinking {
            &["content"][..]
        } else if show_args {
            &["args", "result"][..]
        } else {
            &["result"][..]
        } {
            let Some(value) = item.data.get(*key) else {
                continue;
            };
            let text: Cow<'_, str> = match value {
                ItemValue::Inline(s) => Cow::Borrowed(s),
                ItemValue::Json(v) => Cow::Owned(v.to_string()),
                _ => Cow::Borrowed("[external content]"),
            };
            let mut lines = text.lines();
            let start = rows.len();
            while rows.len() - start < 24 {
                let Some(line) = lines.next() else { break };
                let room = (24 - (rows.len() - start)) * width.max(1);
                let bounded = &line[..line.floor_char_boundary(line.len().min(room * 4))];
                wrap(
                    rows,
                    vec![clip(bounded, room).dark_gray()],
                    "│ ".dark_gray(),
                    width,
                );
                if rows.len() - start > 24 || bounded.len() < line.len() || bounded.width() > room {
                    rows.truncate(start + 24);
                    rows.push(Row::plain(Line::from("│ … output truncated".dark_gray())));
                    continue 'fields;
                }
            }
            let more = lines.count();
            if more > 0 {
                rows.push(Row::plain(Line::from(
                    format!("│ … {more} more lines").dark_gray(),
                )));
            }
        }
    }
}
pub fn clip(text: &str, width: usize) -> String {
    if text.width() <= width {
        return text.to_string();
    }
    let mut used = 0;
    let mut out = String::new();
    for s in text.graphemes(true) {
        used += s.width();
        if used >= width {
            break;
        }
        out.push_str(s);
    }
    if width > 0 {
        out.push('…');
    }
    out
}
fn markdown(rows: &mut Vec<Row>, text: &str, width: usize) {
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        if let Some(lang) = line.trim_start().strip_prefix("```") {
            let code = lines
                .by_ref()
                .take_while(|l| !l.trim_start().starts_with("```"))
                .collect::<Vec<_>>()
                .join("\n");
            let first = rows.len();
            if !lang.trim().is_empty() {
                rows.push(Row::plain(Line::from(vec![
                    "│ ".dark_gray(),
                    lang.trim().to_owned().cyan().italic(),
                ])));
            }
            for raw in code.lines() {
                wrap(
                    rows,
                    vec![Span::raw(raw.replace('\t', "    "))],
                    "│ ".dark_gray(),
                    width,
                );
            }
            let block: std::sync::Arc<str> = code.into();
            for row in &mut rows[first..] {
                row.code = Some(block.clone());
            }
            gap(rows);
        } else {
            if line.is_empty() {
                gap(rows);
                continue;
            }
            let h = line.trim_start_matches('#');
            let trimmed = line.trim_start();
            let (content, prefix, base) = if h.len() < line.len() && h.starts_with(' ') {
                (h.trim_start(), Span::raw(""), Style::new().bold().cyan())
            } else if let Some(rest) = trimmed
                .strip_prefix("- ")
                .or_else(|| trimmed.strip_prefix("* "))
            {
                (
                    rest,
                    format!("{}• ", &line[..line.len() - trimmed.len()]).cyan(),
                    Style::new(),
                )
            } else {
                (line, Span::raw(""), Style::new())
            };
            wrap(rows, styled(content, base), prefix, width);
        }
    }
}
fn styled(mut text: &str, base: Style) -> Vec<Span<'static>> {
    let mut spans = vec![];
    while let Some((before, code)) = text.split_once('`') {
        let Some((literal, after)) = code.split_once('`') else {
            break;
        };
        emphasis(&mut spans, before, base);
        spans.push(Span::styled(literal.to_owned(), base.fg(Color::Yellow)));
        text = after;
    }
    emphasis(&mut spans, text, base);
    spans
}
fn emphasis(spans: &mut Vec<Span<'static>>, mut text: &str, base: Style) {
    let mut from = 0;
    while let Some(at) = text[from..].find('*') {
        let start = from + at;
        let bold = text[start..].starts_with("**");
        let token = if bold { "**" } else { "*" };
        from = start + token.len();
        let rest = &text[from..];
        if !bold
            && (text[..start]
                .ends_with(|c: char| c.is_alphanumeric() || matches!(c, '/' | '_' | '\\'))
                || rest.starts_with(char::is_whitespace))
        {
            continue;
        }
        let Some((inside, after)) = rest.split_once(token) else {
            continue;
        };
        if inside.is_empty()
            || (!bold
                && (inside.ends_with(char::is_whitespace)
                    || after.starts_with(|c: char| {
                        c.is_alphanumeric() || matches!(c, '_' | '/' | '*')
                    })))
        {
            continue;
        }
        let style = if bold {
            base.add_modifier(Modifier::BOLD)
        } else {
            base.italic()
        };
        spans.push(Span::styled(text[..start].to_owned(), base));
        spans.push(Span::styled(inside.to_owned(), style));
        text = after;
        from = 0;
    }
    spans.push(Span::styled(text.to_owned(), base));
}
pub fn wrap(
    rows: &mut Vec<Row>,
    spans: Vec<Span<'static>>,
    mut prefix: Span<'static>,
    width: usize,
) {
    let limit = width.saturating_sub(prefix.width()).max(1);
    let mut line = vec![prefix.clone()];
    let start = rows.len();
    if prefix.content.ends_with("• ") {
        prefix = Span::raw(" ".repeat(prefix.width()));
    }
    let mut x = 0;
    for span in spans {
        let mut part = String::new();
        for word in span.content.split_word_bounds() {
            let w = word.width();
            if x > 0 && x + w > limit && w <= limit {
                line.push(Span::styled(std::mem::take(&mut part), span.style));
                rows.push(Row::plain(Line::from(line)));
                line = vec![prefix.clone()];
                x = 0;
            }
            if rows.len() > start && x == 0 && word.trim().is_empty() {
                continue;
            }
            if w <= limit {
                part.push_str(word);
                x += w;
                continue;
            }
            for g in word.graphemes(true) {
                if x > 0 && x + g.width() > limit {
                    line.push(Span::styled(std::mem::take(&mut part), span.style));
                    rows.push(Row::plain(Line::from(line)));
                    line = vec![prefix.clone()];
                    x = 0;
                }
                part.push_str(g);
                x += g.width();
            }
        }
        line.push(Span::styled(part, span.style));
    }
    rows.push(Row::plain(Line::from(line)));
}

#[test]
fn inline_code_globs_bullets_and_fences_preserve_content() {
    let mut rows = vec![];
    markdown(
        &mut rows,
        "crates/* and *const u8 and `*ptr*` and *text*\n  * nested\n```\ncode\n```\nafter",
        80,
    );
    let text: Vec<_> = rows.iter().map(|r| r.line.to_string()).collect();
    assert_eq!(
        text,
        [
            "crates/* and *const u8 and *ptr* and text",
            "  • nested",
            "│ code",
            "",
            "after"
        ]
    );
    let mut wrapped = vec![];
    markdown(&mut wrapped, "hello world", 5);
    assert_eq!(wrapped[1].line.to_string(), "world");
}

#[test]
fn wrapped_tool_truncation_has_a_single_aligned_trailer() {
    let item: Item = serde_json::from_value(serde_json::json!({
        "id":{"kind":"tool_call","id":"tool"}, "ordinal":1, "created_position":1,"position":1,
        "status":"completed", "shape":{"name":"shell"},
        "data":{"result":{"kind":"inline","value":format!("{}\nnext", "x".repeat(3000))}}
    }))
    .unwrap();
    let mut rows = vec![];
    fold(&mut rows, &item, "tool".into(), true, 50);
    assert_eq!(rows.len(), 26);
    assert_eq!(
        rows.last().unwrap().line.to_string(),
        "│ … output truncated"
    );
}
