use super::{DECODED_LIMIT, PART_LIMIT, ResultText, Text, cancelled};
use quick_xml::{
    Reader,
    events::{BytesStart, Event},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::{Cursor, Read},
};
use tokio_util::sync::CancellationToken;
use zip::ZipArchive;

const INVALID: &str = "document_conversion_failed";
const LIMIT: &str = "document_limit_exceeded";
const MAX_INPUT: usize = 10 * 1024 * 1024;
const MAX_SHEETS: usize = 64;
const MAX_ROWS: usize = 10_000;
const MAX_COLS: usize = 256;
const MAX_CELLS: usize = 100_000;
const MAX_CELL: usize = 32 * 1024;
const WORKBOOK: &str = "xl/workbook.xml";
const WORKBOOK_RELS: &str = "xl/_rels/workbook.xml.rels";
const SHARED: &str = "xl/sharedStrings.xml";

pub(super) fn extract(bytes: &[u8], out: &mut Text, token: &CancellationToken) -> ResultText<()> {
    if bytes.len() > MAX_INPUT {
        return Err(LIMIT);
    }
    let mut archive = ZipArchive::new(Cursor::new(bytes)).map_err(|_| INVALID)?;
    if archive.len() > PART_LIMIT {
        return Err(LIMIT);
    }
    archive.validate_header_consistency().map_err(|_| INVALID)?;
    let mut declared = 0_u64;
    let mut rels = Vec::new();
    for index in 0..archive.len() {
        cancelled(token)?;
        let part = archive.by_index_raw(index).map_err(|_| INVALID)?;
        let name = part.name().map_err(|_| INVALID)?;
        if part.encrypted()
            || !safe_path(name.trim_end_matches('/'))
            || name.starts_with("xl/externalLinks/")
        {
            return Err(INVALID);
        }
        declared = declared.checked_add(part.size()).ok_or(LIMIT)?;
        if declared > DECODED_LIMIT as u64 {
            return Err(LIMIT);
        }
        if name.ends_with(".rels") {
            rels.push(name.into_owned());
        }
    }
    let mut left = DECODED_LIMIT;
    let sheets = workbook(&read_part(&mut archive, WORKBOOK, &mut left, token)?, token)?;
    let mut targets = BTreeMap::new();
    for name in rels {
        let xml = read_part(&mut archive, &name, &mut left, token)?;
        relationships(&xml, name == WORKBOOK_RELS, &mut targets, token)?;
    }
    let shared = if archive.index_for_name(SHARED).is_some() {
        shared_strings(&read_part(&mut archive, SHARED, &mut left, token)?, token)?
    } else {
        Vec::new()
    };
    let mut cell_count = 0;
    let mut seen = BTreeSet::new();
    for (name, id) in sheets {
        let target = targets.get(&id).ok_or(INVALID)?;
        if !seen.insert(target) {
            return Err(INVALID);
        }
        let xml = read_part(&mut archive, target, &mut left, token)?;
        out.line()?;
        out.add("\n## Sheet: ")?;
        append_field(out, &name)?;
        out.add("\n")?;
        worksheet(&xml, &shared, &mut cell_count, out, token)?;
    }
    Ok(())
}

fn safe_path(path: &str) -> bool {
    !path.contains(['\\', ':', '%', '?', '#'])
        && !path.contains(char::is_control)
        && path.split('/').all(|item| !matches!(item, "" | "." | ".."))
}

fn read_part(
    archive: &mut ZipArchive<Cursor<&[u8]>>,
    name: &str,
    left: &mut usize,
    token: &CancellationToken,
) -> ResultText<Vec<u8>> {
    let mut part = archive.by_name(name).map_err(|_| INVALID)?;
    let mut bytes = Vec::new();
    let mut chunk = [0; 16 * 1024];
    loop {
        cancelled(token)?;
        let n = part.read(&mut chunk).map_err(|_| INVALID)?;
        if n == 0 {
            return Ok(bytes);
        }
        *left = left.checked_sub(n).ok_or(LIMIT)?;
        bytes.extend_from_slice(&chunk[..n]);
    }
}

struct Xml<'a> {
    reader: Reader<&'a [u8]>,
    token: &'a CancellationToken,
    depth: usize,
}

impl<'a> Xml<'a> {
    fn new(bytes: &'a [u8], root: &[u8], token: &'a CancellationToken) -> ResultText<Self> {
        let mut reader = Reader::from_reader(bytes);
        reader.config_mut().expand_empty_elements = true;
        let mut xml = Self {
            reader,
            token,
            depth: 0,
        };
        loop {
            match xml.next()? {
                Event::Start(tag) if tag.local_name().as_ref() == root => return Ok(xml),
                Event::Decl(_) | Event::Comment(_) => {}
                Event::Text(text) if text.iter().all(u8::is_ascii_whitespace) => {}
                _ => return Err(INVALID),
            }
        }
    }

    fn next(&mut self) -> ResultText<Event<'a>> {
        cancelled(self.token)?;
        match self.reader.read_event().map_err(|_| INVALID)? {
            Event::DocType(_) => Err(INVALID),
            event @ Event::Start(_) => {
                self.depth += 1;
                if self.depth > 64 {
                    return Err(LIMIT);
                }
                Ok(event)
            }
            event @ Event::End(_) => {
                self.depth = self.depth.checked_sub(1).ok_or(INVALID)?;
                Ok(event)
            }
            Event::Eof if self.depth != 0 => Err(INVALID),
            event => Ok(event),
        }
    }

    fn text(&mut self, out: &mut Text) -> ResultText<()> {
        loop {
            match self.next()? {
                Event::Text(text) => out.add(&text.xml10_content().map_err(|_| INVALID)?)?,
                Event::CData(text) => out.add(&text.xml10_content().map_err(|_| INVALID)?)?,
                Event::GeneralRef(reference) => {
                    if let Some(c) = reference.resolve_char_ref().map_err(|_| INVALID)? {
                        out.add(c.encode_utf8(&mut [0; 4]))?;
                    } else {
                        let name = reference.decode().map_err(|_| INVALID)?;
                        out.add(quick_xml::escape::resolve_xml_entity(&name).ok_or(INVALID)?)?;
                    }
                }
                Event::End(_) => return Ok(()),
                Event::Comment(_) => {}
                _ => return Err(INVALID),
            }
        }
    }
}

fn attr(tag: &BytesStart<'_>, key: &[u8]) -> ResultText<Option<String>> {
    tag.attributes()
        .find_map(|entry| match entry {
            Ok(a) if a.key.as_ref() == key => Some(
                a.normalized_value(quick_xml::XmlVersion::Implicit1_0)
                    .map(std::borrow::Cow::into_owned)
                    .map_err(|_| INVALID),
            ),
            Ok(_) => None,
            Err(_) => Some(Err(INVALID)),
        })
        .transpose()
}

fn workbook(bytes: &[u8], token: &CancellationToken) -> ResultText<Vec<(String, String)>> {
    let mut xml = Xml::new(bytes, b"workbook", token)?;
    let mut result = Vec::new();
    let mut in_sheets = false;
    loop {
        match xml.next()? {
            Event::Start(tag) if tag.local_name().as_ref() == b"sheets" && xml.depth == 2 => {
                in_sheets = true;
            }
            Event::End(_) if xml.depth < 2 => in_sheets = false,
            Event::Start(tag)
                if in_sheets && xml.depth == 3 && tag.local_name().as_ref() == b"sheet" =>
            {
                if result.len() == MAX_SHEETS {
                    return Err(LIMIT);
                }
                let name = attr(&tag, b"name")?.ok_or(INVALID)?;
                let id = attr(&tag, b"r:id")?.ok_or(INVALID)?;
                if name.is_empty() || name.len() > MAX_CELL {
                    return Err(INVALID);
                }
                result.push((name, id));
            }
            Event::Start(tag) if tag.local_name().as_ref() == b"externalReferences" => {
                return Err(INVALID);
            }
            Event::Eof if !result.is_empty() => return Ok(result),
            Event::Eof => return Err(INVALID),
            _ => {}
        }
    }
}

fn relationships(
    bytes: &[u8],
    workbook: bool,
    targets: &mut BTreeMap<String, String>,
    token: &CancellationToken,
) -> ResultText<()> {
    let mut xml = Xml::new(bytes, b"Relationships", token)?;
    loop {
        match xml.next()? {
            Event::Start(tag) if tag.local_name().as_ref() == b"Relationship" && xml.depth == 2 => {
                if attr(&tag, b"TargetMode")?.is_some_and(|mode| mode != "Internal") {
                    return Err(INVALID);
                }
                let kind = attr(&tag, b"Type")?.ok_or(INVALID)?;
                if kind.ends_with("/externalLink") {
                    return Err(INVALID);
                }
                if workbook && kind.ends_with("/worksheet") {
                    let id = attr(&tag, b"Id")?.ok_or(INVALID)?;
                    let target = attr(&tag, b"Target")?.ok_or(INVALID)?;
                    let target = match target.strip_prefix('/') {
                        Some(path) => path.to_owned(),
                        None => format!("xl/{target}"),
                    };
                    if !safe_path(&target)
                        || !target.starts_with("xl/worksheets/")
                        || std::path::Path::new(&target)
                            .extension()
                            .and_then(std::ffi::OsStr::to_str)
                            != Some("xml")
                        || targets.insert(id, target).is_some()
                    {
                        return Err(INVALID);
                    }
                }
            }
            Event::Eof => return Ok(()),
            _ => {}
        }
    }
}

fn shared_strings(bytes: &[u8], token: &CancellationToken) -> ResultText<Vec<String>> {
    let mut xml = Xml::new(bytes, b"sst", token)?;
    let mut result = Vec::new();
    loop {
        match xml.next()? {
            Event::Start(tag) if xml.depth == 2 && tag.local_name().as_ref() == b"si" => {
                if result.len() >= MAX_CELLS {
                    return Err(LIMIT);
                }
                result.push(rich_text(&mut xml)?);
            }
            Event::Eof => return Ok(result),
            _ => {}
        }
    }
}

fn rich_text(xml: &mut Xml<'_>) -> ResultText<String> {
    let container = xml.depth;
    let mut text = Text {
        value: String::new(),
        limit: MAX_CELL,
    };
    let mut rich_run = false;
    loop {
        match xml.next()? {
            Event::Start(tag)
                if xml.depth == container + 1 && tag.local_name().as_ref() == b"r" =>
            {
                rich_run = true;
            }
            Event::Start(tag)
                if tag.local_name().as_ref() == b"t"
                    && (xml.depth == container + 1 || (rich_run && xml.depth == container + 2)) =>
            {
                xml.text(&mut text)?;
            }
            Event::End(_) if xml.depth < container => return Ok(text.value),
            Event::End(_) if xml.depth == container => rich_run = false,
            _ => {}
        }
    }
}

fn coordinates(value: &str) -> ResultText<(usize, usize)> {
    let split = value.bytes().take_while(u8::is_ascii_uppercase).count();
    if split == 0 || split > 3 {
        return Err(INVALID);
    }
    let (col, row) = value.split_at(split);
    let col = col
        .bytes()
        .fold(0, |acc, byte| acc * 26 + usize::from(byte - b'A' + 1));
    let row: usize = row.parse().map_err(|_| INVALID)?;
    if col > MAX_COLS || row > MAX_ROWS {
        return Err(LIMIT);
    }
    if row == 0 {
        return Err(INVALID);
    }
    Ok((row, col))
}

fn worksheet(
    bytes: &[u8],
    shared: &[String],
    count: &mut usize,
    out: &mut Text,
    token: &CancellationToken,
) -> ResultText<()> {
    let mut xml = Xml::new(bytes, b"worksheet", token)?;
    let mut in_rows = false;
    let mut row = 0;
    let mut column = 0;
    let mut printed = 0;
    loop {
        match xml.next()? {
            Event::Start(tag) if xml.depth == 2 && tag.local_name().as_ref() == b"sheetData" => {
                in_rows = true;
            }
            Event::Start(tag)
                if in_rows && xml.depth == 3 && tag.local_name().as_ref() == b"row" =>
            {
                let next =
                    attr(&tag, b"r")?.map_or(Ok(row + 1), |v| v.parse().map_err(|_| INVALID))?;
                if next > MAX_ROWS {
                    return Err(LIMIT);
                }
                if next <= row {
                    return Err(INVALID);
                }
                row = next;
                column = 0;
                printed = 0;
            }
            Event::Start(tag)
                if in_rows && row != 0 && xml.depth == 4 && tag.local_name().as_ref() == b"c" =>
            {
                *count += 1;
                if *count > MAX_CELLS {
                    return Err(LIMIT);
                }
                let (cell_row, next) =
                    attr(&tag, b"r")?.map_or(Ok((row, column + 1)), |v| coordinates(&v))?;
                if next > MAX_COLS {
                    return Err(LIMIT);
                }
                if cell_row != row || next <= column {
                    return Err(INVALID);
                }
                column = next;
                let kind = attr(&tag, b"t")?;
                if let Some(value) = cell(&mut xml, kind.as_deref().unwrap_or("n"), shared)? {
                    if printed == 0 {
                        out.add(&row.to_string())?;
                    }
                    out.add(&"\t".repeat(column - printed))?;
                    append_field(out, &value)?;
                    printed = column;
                }
            }
            Event::End(tag)
                if in_rows
                    && xml.depth == 2
                    && tag.local_name().as_ref() == b"row"
                    && printed > 0 =>
            {
                out.add("\n")?;
            }
            Event::End(_) if xml.depth < 2 => in_rows = false,
            Event::Eof => return Ok(()),
            _ => {}
        }
    }
}

fn cell(xml: &mut Xml<'_>, kind: &str, shared: &[String]) -> ResultText<Option<String>> {
    let depth = xml.depth;
    let mut value = None;
    loop {
        match xml.next()? {
            Event::Start(tag) if xml.depth == depth + 1 && tag.local_name().as_ref() == b"v" => {
                let mut text = Text {
                    value: String::new(),
                    limit: MAX_CELL,
                };
                xml.text(&mut text)?;
                value = Some(text.value);
            }
            Event::Start(tag)
                if xml.depth == depth + 1
                    && tag.local_name().as_ref() == b"is"
                    && kind == "inlineStr" =>
            {
                value = Some(rich_text(xml)?);
            }
            Event::End(_) if xml.depth < depth => break,
            _ => {}
        }
    }
    let Some(value) = value else { return Ok(None) };
    if value.is_empty() {
        return Ok(None);
    }
    let value = match kind {
        "s" => shared
            .get(value.parse::<usize>().map_err(|_| INVALID)?)
            .ok_or(INVALID)?
            .clone(),
        "b" if value == "1" => "TRUE".to_owned(),
        "b" if value == "0" => "FALSE".to_owned(),
        "n" if value.parse::<f64>().is_ok_and(f64::is_finite) => value,
        "inlineStr" | "str" | "d" | "e" => value,
        _ => return Err(INVALID),
    };
    Ok(Some(value))
}

fn append_field(out: &mut Text, value: &str) -> ResultText<()> {
    let mut start = 0;
    for (index, c) in value.char_indices() {
        let escaped = match c {
            '\\' => "\\\\",
            '\r' => "\\r",
            '\n' => "\\n",
            '\t' => "\\t",
            _ => continue,
        };
        out.add(&value[start..index])?;
        out.add(escaped)?;
        start = index + c.len_utf8();
    }
    out.add(&value[start..])
}
