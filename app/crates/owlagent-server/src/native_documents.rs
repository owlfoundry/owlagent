//! Text-only, byte-scoped document conversion. No external processes or document links.
mod xlsx;

use axum::body::Bytes;
use flate2::read::ZlibDecoder;
use hayro_syntax::{
    Pdf,
    content::{TypedIter, ops::TypedInstruction as Op},
    object::{Array, Name, Object, Stream},
};
use owlagent::{
    BoxFuture,
    core::{ErrorKind, SafeFailure},
    harness::capability::{DocumentConverter, DocumentFormat},
};
use quick_xml::{Reader, events::Event};
use std::io::{Cursor, Read};
use tokio_util::sync::CancellationToken;
use zip::ZipArchive;

const DECODED_LIMIT: usize = 16 * 1024 * 1024;
const PART_LIMIT: usize = 256;

pub struct Converter;

impl DocumentConverter for Converter {
    fn convert(
        &self,
        format: DocumentFormat,
        bytes: Bytes,
        max_output_bytes: usize,
        cancel: CancellationToken,
    ) -> BoxFuture<'_, Result<String, SafeFailure>> {
        Box::pin(async move {
            let work_token = cancel.clone();
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => Err("document_cancelled"),
                result = tokio::task::spawn_blocking(move || {
                    let mut text = Text { value: String::new(), limit: max_output_bytes };
                    match format {
                        DocumentFormat::Pdf => pdf(&bytes, &mut text, &work_token)?,
                        DocumentFormat::Office => office(&bytes, &mut text, &work_token)?,
                    }
                    if text.value.trim().is_empty() {
                        return Err("document_no_extractable_text");
                    }
                    Ok(text.value.trim().to_owned())
                }) => result.unwrap_or(Err("document_conversion_failed")),
            };
            result.map_err(|code| {
                let message = match code {
                    "document_cancelled" => "Document conversion was cancelled.",
                    "document_limit_exceeded" => "The document exceeded a conversion limit.",
                    "document_pdf_unsupported" => "PDF conversion requires an unencrypted classic cross-reference table and supported text streams. OCR and custom font maps are not supported.",
                    "document_office_unsupported" => "Office conversion supports modern DOCX, PPTX, and XLSX packages.",
                    "document_no_extractable_text" => "The document contains no supported extractable text.",
                    _ => "The document could not be converted.",
                };
                SafeFailure::new(ErrorKind::CapabilityOrLifecycle, code, message)
            })
        })
    }
}

pub(crate) const XLSX_MEDIA_TYPE: &str =
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

pub(crate) fn xlsx_text(
    bytes: &[u8],
    limit: usize,
    token: &CancellationToken,
) -> ResultText<String> {
    let mut text = Text {
        value: String::new(),
        limit,
    };
    xlsx::extract(bytes, &mut text, token)?;
    Ok(text.value.trim().to_owned())
}

type ResultText<T> = Result<T, &'static str>;

struct Text {
    value: String,
    limit: usize,
}

impl Text {
    fn add(&mut self, value: &str) -> ResultText<()> {
        if value.len() > self.limit.saturating_sub(self.value.len()) {
            return Err("document_limit_exceeded");
        }
        self.value.push_str(value);
        Ok(())
    }

    fn line(&mut self) -> ResultText<()> {
        if !self.value.is_empty() && !self.value.ends_with('\n') {
            self.add("\n")?;
        }
        Ok(())
    }
}

fn cancelled(token: &CancellationToken) -> ResultText<()> {
    if token.is_cancelled() {
        Err("document_cancelled")
    } else {
        Ok(())
    }
}

fn read_bounded(reader: impl Read, left: &mut usize) -> ResultText<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(*left as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| "document_conversion_failed")?;
    *left = left
        .checked_sub(bytes.len())
        .ok_or("document_limit_exceeded")?;
    Ok(bytes)
}

#[expect(
    clippy::too_many_lines,
    reason = "keep the PDF subset gate and page extraction in one byte-scoped flow"
)]
fn pdf(bytes: &[u8], out: &mut Text, token: &CancellationToken) -> ResultText<()> {
    const UNSUPPORTED: &str = "document_pdf_unsupported";
    // Hayro's generic xref/object-stream reader does not bound inflation. Admit only a
    // classic table with no previous/hybrid xref or object stream; decode page streams here.
    let start = bytes
        .windows(9)
        .rposition(|s| s == b"startxref")
        .ok_or(UNSUPPORTED)?;
    let xref = bytes[start + 9..]
        .split(u8::is_ascii_whitespace)
        .find(|part| !part.is_empty())
        .and_then(|part| std::str::from_utf8(part).ok())
        .and_then(|part| part.parse::<usize>().ok())
        .ok_or(UNSUPPORTED)?;
    if !bytes.starts_with(b"%PDF-")
        || xref >= start
        || !bytes[xref..start].starts_with(b"xref")
        || bytes.split(|&b| b == b'/').skip(1).any(|tail| {
            let len = tail
                .iter()
                .position(|&b| b"\0\t\n\x0c\r ()<>[]{}/%".contains(&b))
                .unwrap_or(tail.len());
            Name::new(&tail[..len]).is_some_and(|name| {
                matches!(name.as_ref(), b"Prev" | b"XRefStm" | b"ObjStm" | b"Encrypt")
            })
        })
    {
        return Err(UNSUPPORTED);
    }
    let pdf = Pdf::new(bytes.to_vec()).map_err(|_| UNSUPPORTED)?;
    if pdf.pages().len() > PART_LIMIT {
        return Err("document_limit_exceeded");
    }
    let mut left = DECODED_LIMIT;
    for page in pdf.pages().iter() {
        cancelled(token)?;
        let single = page.raw().get::<Stream<'_>>(b"Contents");
        let array = page.raw().get::<Array<'_>>(b"Contents");
        let streams = single.into_iter().chain(
            array
                .iter()
                .flat_map(hayro_syntax::object::Array::filter_iter::<Stream<'_>>),
        );
        let mut contents = Vec::new();
        for (n, stream) in streams.enumerate() {
            cancelled(token)?;
            if n >= PART_LIMIT {
                return Err("document_limit_exceeded");
            }
            let raw = stream.raw_data();
            let dict = stream.dict();
            let decoded = match dict.get::<Object<'_>>(b"Filter") {
                None => read_bounded(raw.as_ref(), &mut left)?,
                Some(Object::Name(name))
                    if name.as_ref() == b"FlateDecode"
                        && dict.get::<Object<'_>>(b"DecodeParms").is_none() =>
                {
                    read_bounded(ZlibDecoder::new(raw.as_ref()), &mut left)?
                }
                _ => return Err(UNSUPPORTED),
            };
            contents.extend(decoded);
            contents.push(b' ');
        }
        let mut ops = TypedIter::new(&contents);
        let mut page_text = Text {
            value: String::new(),
            limit: out.limit.saturating_sub(out.value.len()),
        };
        // The bytes in a PDF text operator are glyph codes, not necessarily Unicode.
        // Read ASCII only from ordinary single-byte fonts with no remapping.
        let mut text_font = false;
        while let Some(op) = ops.next() {
            match op {
                Op::TextFont(op) => {
                    text_font = page.resources().get_font(op.0).is_some_and(|font| {
                        font.get::<Name<'_>>(b"Subtype")
                            .is_some_and(|n| n.as_ref() == b"Type1")
                            && font.get::<Name<'_>>(b"BaseFont").is_some_and(|n| {
                                matches!(
                                    n.as_ref(),
                                    b"Courier"
                                        | b"Courier-Bold"
                                        | b"Courier-Oblique"
                                        | b"Courier-BoldOblique"
                                        | b"Helvetica"
                                        | b"Helvetica-Bold"
                                        | b"Helvetica-Oblique"
                                        | b"Helvetica-BoldOblique"
                                        | b"Times-Roman"
                                        | b"Times-Bold"
                                        | b"Times-Italic"
                                        | b"Times-BoldItalic"
                                )
                            })
                            && font.get::<Object<'_>>(b"ToUnicode").is_none()
                            && match font.get::<Object<'_>>(b"Encoding") {
                                None => true,
                                Some(Object::Name(n)) => matches!(
                                    n.as_ref(),
                                    b"WinAnsiEncoding" | b"MacRomanEncoding" | b"StandardEncoding"
                                ),
                                _ => false,
                            }
                    });
                }
                Op::ShowText(op) if text_font => pdf_string(op.0.as_bytes(), &mut page_text)?,
                Op::ShowTexts(op) if text_font => {
                    for text in op.0.filter_iter::<hayro_syntax::object::String<'_>>() {
                        pdf_string(text.as_bytes(), &mut page_text)?;
                    }
                }
                Op::NextLineAndShowText(op) if text_font => {
                    page_text.line()?;
                    pdf_string(op.0.as_bytes(), &mut page_text)?;
                }
                Op::ShowTextWithParameters(op) if text_font => {
                    page_text.line()?;
                    pdf_string(op.2.as_bytes(), &mut page_text)?;
                }
                Op::NextLine(_)
                | Op::NextLineAndSetLeading(_)
                | Op::NextLineUsingLeading(_)
                | Op::EndText(_) => page_text.line()?,
                _ => {}
            }
        }
        if !page_text.value.trim().is_empty() {
            out.line()?;
            out.add(&page_text.value)?;
        }
    }
    Ok(())
}

fn pdf_string(bytes: &[u8], out: &mut Text) -> ResultText<()> {
    if bytes.iter().all(|b| b.is_ascii_graphic() || *b == b' ') {
        out.add(std::str::from_utf8(bytes).map_err(|_| "document_pdf_unsupported")?)?;
    }
    Ok(())
}

fn office(bytes: &[u8], out: &mut Text, token: &CancellationToken) -> ResultText<()> {
    let mut archive =
        ZipArchive::new(Cursor::new(bytes)).map_err(|_| "document_office_unsupported")?;
    if archive.index_for_name("xl/workbook.xml").is_some() {
        return xlsx::extract(bytes, out, token);
    }
    let mut left = DECODED_LIMIT;
    if let Ok(part) = archive.by_name("word/document.xml") {
        let xml = read_bounded(part, &mut left)?;
        return office_text(&xml, out, token);
    }
    let mut slides = archive
        .file_names()
        .filter_map(|path| {
            let path = path.ok()?;
            let number = path
                .strip_prefix("ppt/slides/slide")?
                .strip_suffix(".xml")?
                .parse::<u32>()
                .ok()?;
            Some((number, path.into_owned()))
        })
        .collect::<Vec<_>>();
    if slides.is_empty() {
        return Err("document_office_unsupported");
    }
    if slides.len() > PART_LIMIT {
        return Err("document_limit_exceeded");
    }
    slides.sort_unstable();
    for (number, name) in slides {
        cancelled(token)?;
        let part = archive
            .by_name(&name)
            .map_err(|_| "document_conversion_failed")?;
        let xml = read_bounded(part, &mut left)?;
        out.line()?;
        out.add(&format!("\n## Slide {number}\n\n"))?;
        office_text(&xml, out, token)?;
    }
    Ok(())
}

fn office_text(bytes: &[u8], out: &mut Text, token: &CancellationToken) -> ResultText<()> {
    const INVALID: &str = "document_conversion_failed";
    let mut xml = Reader::from_reader(bytes);
    let mut inside_text = false;
    loop {
        cancelled(token)?;
        match xml.read_event().map_err(|_| INVALID)? {
            Event::Start(tag) if tag.local_name().as_ref() == b"t" => inside_text = true,
            Event::End(tag) if tag.local_name().as_ref() == b"t" => inside_text = false,
            Event::End(tag) if tag.local_name().as_ref() == b"p" => out.line()?,
            Event::Empty(tag) if tag.local_name().as_ref() == b"tab" => out.add("\t")?,
            Event::Empty(tag) if tag.local_name().as_ref() == b"br" => out.line()?,
            Event::Text(text) if inside_text => {
                out.add(&text.xml10_content().map_err(|_| INVALID)?)?;
            }
            Event::CData(text) if inside_text => {
                out.add(&text.xml10_content().map_err(|_| INVALID)?)?;
            }
            Event::GeneralRef(reference) if inside_text => {
                if let Some(c) = reference.resolve_char_ref().map_err(|_| INVALID)? {
                    out.add(c.encode_utf8(&mut [0; 4]))?;
                } else {
                    let name = reference.decode().map_err(|_| INVALID)?;
                    out.add(quick_xml::escape::resolve_xml_entity(&name).ok_or(INVALID)?)?;
                }
            }
            Event::DocType(_) => return Err(INVALID),
            Event::Eof => return Ok(()),
            _ => {}
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use flate2::{Compression, write::ZlibEncoder};
    use std::io::Write;
    use zip::{ZipWriter, write::SimpleFileOptions};

    fn classic_pdf(content: &[u8], trailer: &str) -> Vec<u8> {
        let mut pdf = b"%PDF-1.4\n".to_vec();
        let mut offsets = Vec::new();
        let mut append = |body: &[u8]| {
            offsets.push(pdf.len());
            writeln!(pdf, "{} 0 obj", offsets.len()).unwrap();
            pdf.extend_from_slice(body);
            pdf.extend_from_slice(b"\nendobj\n");
        };
        append(b"<< /Type /Catalog /Pages 2 0 R >>");
        append(b"<< /Type /Pages /Count 1 /Kids [3 0 R] >>");
        append(b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>");
        let mut zlib = ZlibEncoder::new(Vec::new(), Compression::fast());
        zlib.write_all(content).unwrap();
        let compressed = zlib.finish().unwrap();
        let mut stream = format!(
            "<< /Length {} /Filter /FlateDecode >>\nstream\n",
            compressed.len()
        )
        .into_bytes();
        stream.extend_from_slice(&compressed);
        stream.extend_from_slice(b"\nendstream");
        append(&stream);
        append(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>");
        let xref = pdf.len();
        write!(pdf, "xref\n0 6\n0000000000 65535 f \n").unwrap();
        for offset in offsets {
            writeln!(pdf, "{offset:010} 00000 n ").unwrap();
        }
        write!(
            pdf,
            "trailer\n<< /Size 6 /Root 1 0 R {trailer} >>\nstartxref\n{xref}\n%%EOF\n"
        )
        .unwrap();
        pdf
    }

    fn package(parts: &[(&str, &str)]) -> Vec<u8> {
        let mut zip = ZipWriter::new(Cursor::new(Vec::new()));
        for (name, xml) in parts {
            zip.start_file(
                *name,
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated),
            )
            .unwrap();
            zip.write_all(xml.as_bytes()).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }

    const BOOK: &str = "<workbook xmlns:r='http://schemas.openxmlformats.org/officeDocument/2006/relationships'><sheets><sheet name='First &amp; Main' r:id='r2'/><sheet name='Second' r:id='r1'/></sheets></workbook>";
    const RELS: &str = "<Relationships><Relationship Id='r1' Type='http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet' Target='worksheets/sheet1.xml'/><Relationship Id='r2' Type='http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet' Target='/xl/worksheets/sheet2.xml'/></Relationships>";
    const STRINGS: &str =
        "<sst><si><r><t>snow</t></r><r><t>&amp;ice</t></r><rPh><t>phonetic</t></rPh></si></sst>";
    const FIRST: &str = "<worksheet><sheetData><row r='4'><c r='B4' t='s'><v>0</v></c><c r='C4' t='b'><v>1</v></c><c r='E4'><f>2*3</f><v>6</v></c></row></sheetData></worksheet>";
    const SECOND: &str = "<worksheet><sheetData><row><c t='inlineStr'><is><t>one&#x9;two&#xA;three</t></is></c></row></sheetData></worksheet>";

    fn workbook(rels: &str, first: &str) -> Vec<u8> {
        package(&[
            ("xl/workbook.xml", BOOK),
            ("xl/_rels/workbook.xml.rels", rels),
            ("xl/worksheets/sheet1.xml", SECOND),
            ("xl/worksheets/sheet2.xml", first),
            ("xl/sharedStrings.xml", STRINGS),
        ])
    }

    pub(crate) fn sample_workbook() -> Vec<u8> {
        workbook(RELS, FIRST)
    }

    #[tokio::test]
    async fn xlsx_uses_workbook_order_and_projects_only_cell_values() {
        let bytes = sample_workbook();
        let cancel = CancellationToken::new();
        let expected = "## Sheet: First & Main\n4\t\tsnow&ice\tTRUE\t\t6\n\n## Sheet: Second\n1\tone\\ttwo\\nthree";
        assert_eq!(xlsx_text(&bytes, 2048, &cancel).unwrap(), expected);
        assert_eq!(
            Converter
                .convert(DocumentFormat::Office, bytes.into(), 2048, cancel)
                .await
                .unwrap(),
            expected
        );
    }

    #[test]
    fn xlsx_rejects_links_traversal_entities_limits_and_cancellation() {
        let cancel = CancellationToken::new();
        let external = RELS.replace("Id='r1'", "Id='r1' TargetMode='External'");
        let traversal = RELS.replace("worksheets/sheet1.xml", "worksheets/../sheet1.xml");
        let dtd = format!("<!DOCTYPE worksheet [<!ENTITY e SYSTEM 'file:///etc/passwd'>]>{FIRST}");
        let over = FIRST.replace("B4", "IW4");
        for (rels, sheet, expected) in [
            (external.as_str(), FIRST, "document_conversion_failed"),
            (traversal.as_str(), FIRST, "document_conversion_failed"),
            (RELS, dtd.as_str(), "document_conversion_failed"),
            (RELS, over.as_str(), "document_limit_exceeded"),
        ] {
            assert_eq!(
                xlsx_text(&workbook(rels, sheet), 2048, &cancel),
                Err(expected)
            );
        }
        let bytes = workbook(RELS, FIRST);
        assert_eq!(
            xlsx_text(&bytes, 8, &cancel),
            Err("document_limit_exceeded")
        );
        cancel.cancel();
        assert_eq!(xlsx_text(&bytes, 2048, &cancel), Err("document_cancelled"));
    }

    #[tokio::test]
    async fn pdf_reads_single_byte_text_from_deflate_and_rejects_escaped_encryption_key() {
        let content = b"BT /F1 12 Tf 20 100 Td (First line) Tj T* [(Sec) 0 (ond)] TJ ET";
        let actual = Converter
            .convert(
                DocumentFormat::Pdf,
                classic_pdf(content, "").into(),
                64,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(actual, "First line\nSecond");
        assert!(
            Converter
                .convert(
                    DocumentFormat::Pdf,
                    classic_pdf(content, "/Encr#79pt 1 0 R").into(),
                    64,
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn office_reads_unicode_text_and_rejects_entities_and_oversize_output() {
        let bytes = package(&[(
            "word/document.xml",
            "<w:document xmlns:w='urn:test'><w:p><w:r><w:t>A &amp; B &#x1F986;</w:t></w:r></w:p><w:p><w:r><w:t>Next</w:t></w:r></w:p></w:document>",
        )]);
        let actual = Converter
            .convert(
                DocumentFormat::Office,
                bytes.clone().into(),
                64,
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert_eq!(actual, "A & B 🦆\nNext");
        assert!(
            Converter
                .convert(
                    DocumentFormat::Office,
                    bytes.into(),
                    8,
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
        let bytes = package(&[(
            "word/document.xml",
            "<!DOCTYPE d SYSTEM 'https://example.invalid/external'><d><t>&external;</t></d>",
        )]);
        assert!(
            Converter
                .convert(
                    DocumentFormat::Office,
                    bytes.into(),
                    64,
                    CancellationToken::new()
                )
                .await
                .is_err()
        );
    }

    #[test]
    fn expanded_input_is_bounded() {
        let mut encoder = ZlibEncoder::new(Vec::new(), Compression::fast());
        encoder.write_all(&[0; 8192]).unwrap();
        let compressed = encoder.finish().unwrap();
        assert_eq!(
            read_bounded(ZlibDecoder::new(&compressed[..]), &mut 2048).unwrap_err(),
            "document_limit_exceeded"
        );
    }
}
