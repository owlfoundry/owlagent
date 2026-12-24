//! Bounded size of compact JSON without allocating the wire representation.

use std::io;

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

#[cfg(test)]
mod tests {
    use serde::{Serialize, Serializer, ser::SerializeSeq};
    use serde_json::json;

    use super::compact_bytes;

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
