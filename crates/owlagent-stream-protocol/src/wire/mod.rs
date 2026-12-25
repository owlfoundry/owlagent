//! Typed AG-UI 1.0 wire values. Open JSON stays opaque at protocol boundaries.

mod decode;
mod event;
mod input;

pub use decode::{DecodeError, DecodeWarnings, WireWarning, decode_event, decode_run_input};
pub use event::*;
pub use input::*;
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};

pub const PROTOCOL_VERSION: &str = "1.0";
const SAFE_INTEGER: i64 = 9_007_199_254_740_991;

pub type JsonObject = Map<String, Value>;
pub type Metadata = JsonObject;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("number is outside the AG-UI safe integer range")]
pub struct OutOfRange;

macro_rules! safe_integer {
    ($name:ident, $inner:ty, $wire:literal, $range:expr) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
        #[serde(try_from = $wire)]
        pub struct $name($inner);

        impl TryFrom<$inner> for $name {
            type Error = OutOfRange;

            fn try_from(value: $inner) -> Result<Self, Self::Error> {
                if ($range).contains(&value) {
                    Ok(Self(value))
                } else {
                    Err(OutOfRange)
                }
            }
        }

        impl $name {
            #[must_use]
            pub const fn get(self) -> $inner {
                self.0
            }
        }
    };
}

safe_integer!(Timestamp, i64, "i64", -SAFE_INTEGER..=SAFE_INTEGER);
safe_integer!(TokenCount, u64, "u64", 0..=SAFE_INTEGER.unsigned_abs());

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
#[error("null is not allowed in this position")]
pub struct UnexpectedNull;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "Value")]
pub struct NonNullJson(Value);

impl TryFrom<Value> for NonNullJson {
    type Error = UnexpectedNull;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        if value.is_null() {
            Err(UnexpectedNull)
        } else {
            Ok(Self(value))
        }
    }
}

impl NonNullJson {
    #[must_use]
    pub const fn value(&self) -> &Value {
        &self.0
    }
}

fn present<'de, T: DeserializeOwned, D: Deserializer<'de>>(
    input: D,
) -> Result<Option<T>, D::Error> {
    let value = Value::deserialize(input)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(UnexpectedNull));
    }
    T::deserialize(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn present_json<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(input).map(Some)
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BaseEvent {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub timestamp: Option<Timestamp>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub raw_event: Option<NonNullJson>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    pub metadata: Option<Metadata>,
}

/// Retain ordinary user/tool history but omit presentation-only activity on outgoing input.
impl RunAgentInput {
    #[must_use]
    pub fn for_run(mut self) -> Self {
        self.messages
            .retain(|message| !matches!(message, Message::Activity { .. }));
        self
    }
}
