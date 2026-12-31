//! Sparse model-control layers and their resolved public projection.
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;
#[cfg(feature = "openapi")]
use utoipa::openapi::{
    RefOr, Schema,
    schema::{ObjectBuilder, SchemaType, Type},
};

macro_rules! control_values {
    ($name:ident, $axis_schema:ident { $($variant:ident = $wire:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
        #[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
        #[serde(rename_all = "lowercase")]
        pub enum $name { $($variant),+ }

        #[cfg(feature = "openapi")]
        fn $axis_schema() -> RefOr<Schema> {
            ObjectBuilder::new()
                .schema_type([Type::String, Type::Null].into_iter().collect::<SchemaType>())
                .enum_values(Some([$(serde_json::json!($wire)),+, serde_json::json!("default"), serde_json::Value::Null]))
                .into()
        }
        impl $name {
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $wire),+ }
            }
        }
    };
}

control_values!(Thinking, thinking_schema { Off = "off", Minimal = "minimal", Low = "low", Medium = "medium", High = "high", Xhigh = "xhigh" });
control_values!(Fast, fast_schema { On = "on", Off = "off", Ultrafast = "ultrafast" });
control_values!(ReasoningMode, reasoning_mode_schema { Standard = "standard", Pro = "pro" });

/// An omitted axis is unchanged in a patch. Null or "default" removes the axis
/// from that layer, allowing the next lower layer to supply it.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ModelControls {
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(schema_with = thinking_schema))]
    pub thinking: Option<Option<Thinking>>,
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(schema_with = fast_schema))]
    pub fast: Option<Option<Fast>>,
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(schema_with = reasoning_mode_schema))]
    pub reasoning_mode: Option<Option<ReasoningMode>>,
    #[serde(skip_serializing_if = "Option::is_none", deserialize_with = "nullable")]
    #[cfg_attr(feature = "openapi", schema(schema_with = service_tier_schema))]
    pub service_tier: Option<Option<String>>,
}

#[cfg(feature = "openapi")]
fn service_tier_schema() -> RefOr<Schema> {
    ObjectBuilder::new()
        .schema_type(
            [Type::String, Type::Null]
                .into_iter()
                .collect::<SchemaType>(),
        )
        .into()
}

#[expect(
    clippy::option_option,
    reason = "wire clear differs from an omitted field"
)]
fn nullable<'de, D: Deserializer<'de>, T: DeserializeOwned>(
    input: D,
) -> Result<Option<Option<T>>, D::Error> {
    let value = serde_json::Value::deserialize(input)?;
    if value.is_null() || value.as_str() == Some("default") {
        return Ok(Some(None));
    }
    serde_json::from_value(value)
        .map(|value| Some(Some(value)))
        .map_err(serde::de::Error::custom)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ControlSource {
    ModelPreset,
    GlobalDefaults,
    Agent,
    Thread,
    Run,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ModelControlAxis {
    pub available: bool,
    pub reason: Option<String>,
    pub value: Option<String>,
    pub source: Option<ControlSource>,
    pub choices: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ModelControlView {
    pub model_id: Option<String>,
    pub controls: BTreeMap<String, ModelControlAxis>,
}
