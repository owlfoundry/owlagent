//! Keep caret offsets on UTF-8 boundaries. A folded paste occupies one editing
//! unit; backspace removes the whole unit, never an invisible part of it.
use crossterm::event::{KeyCode, KeyEvent, KeyModifiers as Mod};
use std::ops::Range;
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

#[derive(Default, Clone)]
struct Buffer {
    text: String,
    cursor: usize,
    pastes: Vec<Range<usize>>,
    splice: Option<(Range<usize>, String)>,
}
impl Buffer {
    fn previous(&self) -> usize {
        if let Some(p) = self.pastes.iter().find(|p| p.end == self.cursor) {
            return p.start;
        }
        self.text[..self.cursor]
            .grapheme_indices(true)
            .next_back()
            .map_or(0, |(i, _)| i)
    }
    fn next(&self) -> usize {
        if let Some(p) = self.pastes.iter().find(|p| p.start == self.cursor) {
            return p.end;
        }
        self.cursor
            + self.text[self.cursor..]
                .graphemes(true)
                .next()
                .map_or(0, str::len)
    }
    fn word(&mut self, forward: bool) {
        let mut seen = false;
        loop {
            let at = if forward {
                self.next()
            } else {
                self.previous()
            };
            if at == self.cursor {
                break;
            }
            let unit = &self.text[at.min(self.cursor)..at.max(self.cursor)];
            if seen && unit.trim().is_empty() {
                break;
            }
            seen |= !unit.trim().is_empty();
            self.cursor = at;
        }
    }
    fn replace(&mut self, range: Range<usize>, text: &str) {
        let cursor = range.start + text.len();
        self.pastes.retain_mut(|p| {
            if p.start >= range.end {
                p.start = p.start - range.end + cursor;
                p.end = p.end - range.end + cursor;
                true
            } else {
                p.end <= range.start
            }
        });
        self.splice = Some((range.clone(), text.to_owned()));
        self.text.replace_range(range, text);
        self.cursor = cursor;
    }
    fn line(&self) -> Range<usize> {
        let is_break = |i: &usize| !self.pastes.iter().any(|p| p.contains(i));
        let start = self.text[..self.cursor]
            .rmatch_indices('\n')
            .map(|(i, _)| i)
            .find(is_break)
            .map_or(0, |i| i + 1);
        let end = self.text[self.cursor..]
            .match_indices('\n')
            .map(|(i, _)| i + self.cursor)
            .find(is_break)
            .unwrap_or(self.text.len());
        start..end
    }
    fn vertical(&mut self, up: bool) -> bool {
        let line = self.line();
        if (up && line.start == 0) || (!up && line.end == self.text.len()) {
            return false;
        }
        let column = self.text[line.start..self.cursor].graphemes(true).count();
        self.cursor = if up { line.start - 1 } else { line.end + 1 };
        let target = self.line();
        self.cursor = target.start;
        for _ in 0..column {
            if self.cursor == target.end {
                break;
            }
            self.cursor = self.next();
        }
        true
    }
}

#[derive(Default)]
pub struct Composer {
    buffer: Buffer,
    history: Vec<String>,
    browsing: Option<(usize, Buffer)>,
}
impl Composer {
    pub fn text(&self) -> &str {
        &self.buffer.text
    }
    pub fn positions(&self) -> (usize, &[Range<usize>]) {
        (self.buffer.cursor, &self.buffer.pastes)
    }
    pub fn take_splice(&mut self) -> Option<(Range<usize>, String)> {
        self.buffer.splice.take()
    }
    pub fn project(&mut self, text: String, cursor: usize, pastes: Vec<Range<usize>>) {
        self.browsing = None;
        self.buffer = Buffer {
            text,
            cursor,
            pastes,
            splice: None,
        };
    }
    pub fn add_fold(&mut self, range: Range<usize>) {
        self.buffer.cursor = range.end;
        if !self.buffer.pastes.contains(&range) {
            self.buffer.pastes.push(range);
        }
    }
    pub fn before_cursor(&self) -> &str {
        &self.text()[..self.buffer.cursor]
    }
    pub fn insert(&mut self, text: &str) {
        let i = self.buffer.cursor;
        self.buffer.replace(i..i, text);
    }
    pub fn paste(&mut self, text: &str) {
        let text = text.replace("\r\n", "\n").replace('\r', "\n");
        let start = self.buffer.cursor;
        self.insert(&text);
        if text.lines().count() > 4 || text.len() > 512 {
            self.buffer.pastes.push(start..self.buffer.cursor);
        }
    }
    pub fn complete_file(&mut self, path: &str) {
        if let Some(start) = self.before_cursor().rfind('@') {
            self.buffer
                .replace(start..self.buffer.cursor, &format!("@{path} "));
        }
    }
    pub fn take(&mut self) -> String {
        self.browsing = None;
        std::mem::take(&mut self.buffer).text
    }
    pub fn remember(&mut self, text: String) {
        if self.history.last() != Some(&text) {
            if self.history.len() == 100 {
                self.history.remove(0);
            }
            self.history.push(text);
        }
    }
    #[cfg(test)]
    fn submit(&mut self) -> String {
        let text = self.take();
        self.remember(text.clone());
        text
    }
    fn history(&mut self, up: bool) {
        if self.history.is_empty() || (!up && self.browsing.is_none()) {
            return;
        }
        let (at, saved) = self
            .browsing
            .take()
            .unwrap_or_else(|| (self.history.len(), std::mem::take(&mut self.buffer)));
        let next = if up { at.saturating_sub(1) } else { at + 1 };
        if next == self.history.len() {
            self.buffer = saved;
        } else {
            let text = self.history[next].clone();
            self.buffer = Buffer {
                cursor: text.len(),
                text,
                pastes: vec![],
                splice: None,
            };
            self.browsing = Some((next, saved));
        }
    }
    pub fn edit(&mut self, key: KeyEvent) {
        let m = key.modifiers;
        let ctrl = m.contains(Mod::CONTROL);
        let word = m.intersects(Mod::ALT | Mod::CONTROL);
        let buf = &mut self.buffer;
        let i = buf.cursor;
        match key.code {
            KeyCode::Char('a') if ctrl => buf.cursor = buf.line().start,
            KeyCode::Char('e') if ctrl => buf.cursor = buf.line().end,
            KeyCode::Home => buf.cursor = buf.line().start,
            KeyCode::End => buf.cursor = buf.line().end,
            KeyCode::Left if word => buf.word(false),
            KeyCode::Right if word => buf.word(true),
            KeyCode::Char('b') if m.contains(Mod::ALT) => buf.word(false),
            KeyCode::Char('f') if m.contains(Mod::ALT) => buf.word(true),
            KeyCode::Left => buf.cursor = buf.previous(),
            KeyCode::Right => buf.cursor = buf.next(),
            KeyCode::Up | KeyCode::Down => {
                let up = key.code == KeyCode::Up;
                if !buf.vertical(up) {
                    self.history(up);
                }
            }
            KeyCode::Backspace => buf.replace(buf.previous()..i, ""),
            KeyCode::Delete => buf.replace(i..buf.next(), ""),
            KeyCode::Char('w') if ctrl => {
                buf.word(false);
                buf.replace(buf.cursor..i, "");
            }
            KeyCode::Char('u') if ctrl => buf.replace(buf.line().start..i, ""),
            KeyCode::Char('d') if ctrl => buf.replace(i..buf.next(), ""),
            KeyCode::Char('j') if ctrl => self.insert("\n"),
            KeyCode::Enter => self.insert("\n"),
            KeyCode::Char(c) if !word => self.insert(&c.to_string()),
            _ => (),
        }
    }
    pub fn rows(&self, width: usize) -> (Vec<String>, (usize, usize)) {
        let mut text = self.text().to_owned();
        let mut cursor = self.buffer.cursor;
        let mut folds = self.buffer.pastes.clone();
        folds.sort_unstable_by_key(|p| p.start);
        for p in folds.into_iter().rev() {
            let paste = &text[p.clone()];
            let label = if paste.starts_with(owlagent_protocol::draft::TOKEN_MARKER) {
                "[Attachment]".into()
            } else if paste.contains('\n') {
                format!("[Pasted {} lines]", paste.lines().count())
            } else {
                format!("[Pasted {} chars]", paste.chars().count())
            };
            if cursor >= p.end {
                cursor = cursor - p.len() + label.len();
            }
            text.replace_range(p, &label);
        }
        let mut rows = vec![String::new()];
        let mut caret = (0, 0);
        let mut x = 0;
        for (i, g) in text
            .grapheme_indices(true)
            .chain(std::iter::once((text.len(), "")))
        {
            let g = if g == "\t" { "    " } else { g };
            if g != "\n" && x > 0 && x + g.width().max(1) > width.max(1) {
                rows.push(String::new());
                x = 0;
            }
            if i <= cursor {
                caret = (x, rows.len() - 1);
            }
            if g == "\n" {
                rows.push(String::new());
                x = 0;
            } else if g.chars().any(char::is_control) {
                rows.last_mut().unwrap().push('�');
                x += 1;
            } else {
                rows.last_mut().unwrap().push_str(g);
                x += g.width();
            }
        }
        (rows, caret)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn key(c: char) -> KeyEvent {
        KeyEvent::new(KeyCode::Char(c), Mod::CONTROL)
    }
    #[test]
    fn folded_pastes_are_atomic_and_send_original_text() {
        let mut c = Composer::default();
        c.insert("界");
        c.paste("one\r\ntwo\nthree\nfour\nfive");
        assert_eq!(c.rows(40).0, ["界[Pasted 5 lines]"]);
        c.edit(KeyCode::Left.into());
        c.insert("x");
        assert_eq!(c.rows(40).1, (3, 0));
        assert_eq!(c.submit(), "界xone\ntwo\nthree\nfour\nfive");
        c.paste(&"界".repeat(200));
        assert_eq!(c.rows(40).0, ["[Pasted 200 chars]"]);
        c.edit(KeyCode::Home.into());
        c.edit(key('d'));
        c.paste("1\n2\n3\n4\n5");
        c.edit(KeyCode::Backspace.into());
        assert_eq!(c.text(), "");
    }
    #[test]
    fn unicode_motion_line_kills_and_draft_history() {
        let mut c = Composer::default();
        c.insert("one two");
        c.edit(key('w'));
        c.insert("界");
        c.edit(key('j'));
        c.insert("two");
        c.edit(KeyCode::Up.into());
        c.edit(key('e'));
        c.edit(key('u'));
        assert_eq!(c.submit(), "\ntwo");
        c.insert("unsent");
        c.edit(KeyCode::Up.into());
        c.edit(KeyCode::Down.into());
        assert_eq!(c.text(), "unsent");
        c.edit(KeyEvent::new(KeyCode::Char('b'), Mod::ALT));
        c.edit(key('e'));
        c.edit(key('u'));
        assert_eq!(c.text(), "");
    }
}
