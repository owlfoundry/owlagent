//! Bounded size of compact JSON without allocating the wire representation.

use std::io;

use bytes::Bytes;
use owlagent_core::{BytesValue, Content, MediaSource};
use serde::Serialize;

pub(crate) fn compact_bytes(value: &impl Serialize, limit: usize) -> Option<usize> {
    struct Count {
        bytes: usize,
        limit: usize,
    }
    impl io::Write for Count {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if data.len() > self.limit - self.bytes {
                return Err(io::Error::other("serialized limit"));
            }
            self.bytes += data.len();
            Ok(data.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut writer = Count { bytes: 0, limit };
    serde_json::to_writer(&mut writer, value).ok()?;
    Some(writer.bytes)
}

/// Count media inline bytes by their padded base64 length rather than encoding them.
pub(crate) fn compact_content_bytes(content: &[Content], limit: usize) -> Option<usize> {
    fn inline(content: &mut Content) -> Option<&mut Bytes> {
        let (Content::Image { source, .. }
        | Content::Audio { source, .. }
        | Content::Video { source, .. }
        | Content::Document { source, .. }) = content
        else {
            return None;
        };
        if let MediaSource::Bytes(BytesValue::Inline(bytes)) = source {
            Some(bytes)
        } else {
            None
        }
    }

    if !content.iter().any(|part| {
        matches!(
            part,
            Content::Image {
                source: MediaSource::Bytes(BytesValue::Inline(_)),
                ..
            } | Content::Audio {
                source: MediaSource::Bytes(BytesValue::Inline(_)),
                ..
            } | Content::Video {
                source: MediaSource::Bytes(BytesValue::Inline(_)),
                ..
            } | Content::Document {
                source: MediaSource::Bytes(BytesValue::Inline(_)),
                ..
            }
        )
    }) {
        return compact_bytes(&content, limit);
    }
    let mut envelope = content.to_vec();
    let mut encoded = 0usize;
    for bytes in envelope.iter_mut().filter_map(inline) {
        encoded = encoded.checked_add(base64::encoded_len(bytes.len(), true)?)?;
        *bytes = Bytes::new();
    }
    compact_bytes(&envelope, limit.checked_sub(encoded)?)?.checked_add(encoded)
}

#[cfg(test)]
mod tests {
    use serde::{Serialize, Serializer, ser::SerializeSeq};
    use serde_json::json;

    use super::{Bytes, BytesValue, Content, MediaSource, compact_bytes, compact_content_bytes};

    #[test]
    fn media_envelope_counts_base64_padding_and_json_escaping_exactly() {
        let payload = |bytes| Content::Image {
            media_type: "image/png".into(),
            source: MediaSource::Bytes(BytesValue::Inline(Bytes::from_static(bytes))),
            detail: Some("quote:\"\n".into()),
        };
        let content = [
            payload(b""),
            payload(b"\xff"),
            payload(b"\0\xff"),
            payload(b"\0\xff\xff"),
            Content::Text("abc\n".into()),
        ];
        let exact = serde_json::to_vec(&content).unwrap().len();
        assert_eq!(compact_content_bytes(&content, exact), Some(exact));
        assert_eq!(compact_content_bytes(&content, exact - 1), None);
    }

    #[test]
    fn counts_wire_escaping_and_rejects_one_byte_over_budget() {
        let value = json!({"quoted\nkey": ["\"", "\u{0000}", "茂"]});
        let exact = serde_json::to_vec(&value).unwrap().len();
        assert_eq!(compact_bytes(&value, exact), Some(exact));
        assert_eq!(compact_bytes(&value, exact - 1), None);
        assert_eq!(compact_bytes(&value, 0), None);
    }

    #[test]
    fn limit_stops_serialization_before_later_elements() {
        struct Large;
        impl Serialize for Large {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut items = serializer.serialize_seq(Some(2))?;
                items.serialize_element("over the limit")?;
                panic!("an oversize element must stop serialization");
            }
        }
        assert_eq!(compact_bytes(&Large, 3), None);
    }
}
