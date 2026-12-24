use std::{collections::BTreeMap, fmt};

use owlagent_core::NonNegativeDecimal;
use serde::{Deserialize, Deserializer, de};
use serde_json::value::RawValue;
use time::{Date, OffsetDateTime, PrimitiveDateTime, format_description::well_known::Iso8601};

use crate::CompileError;

#[derive(Deserialize)]
pub(crate) struct Provider {
    pub id: String,
    #[serde(rename = "provider_match")]
    pub predicate: Option<Clause>,
    pub models: Vec<Model>,
}

#[derive(Deserialize)]
pub(crate) struct Model {
    pub id: String,
    #[serde(rename = "match")]
    pub predicate: Clause,
    pub prices: Box<RawValue>,
    pub price_variants: Option<Vec<Variant>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Clause {
    Equals(String),
    Or(Vec<Self>),
    // The compiler does not execute these predicates, but still validates their syntax.
    And(Vec<Self>),
    Contains(String),
    StartsWith(String),
    EndsWith(String),
    Regex(String),
}

impl Clause {
    pub fn collect_exact<'a>(&'a self, out: &mut Vec<&'a str>) -> bool {
        match self {
            Self::Equals(value) => {
                out.push(value);
                true
            }
            Self::Or(clauses) => clauses.iter().all(|clause| clause.collect_exact(out)),
            Self::And(_)
            | Self::Contains(_)
            | Self::StartsWith(_)
            | Self::EndsWith(_)
            | Self::Regex(_) => false,
        }
    }

    pub fn valid(&self) -> bool {
        match self {
            Self::And(clauses) | Self::Or(clauses) => {
                !clauses.is_empty() && clauses.iter().all(Self::valid)
            }
            Self::Equals(value)
            | Self::Contains(value)
            | Self::StartsWith(value)
            | Self::EndsWith(value)
            | Self::Regex(value) => !value.trim().is_empty(),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Variant {
    pub when: UniqueMap<String>,
    #[serde(default)]
    pub constraint: Constraint,
    pub prices: Rates,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Conditional {
    #[serde(default)]
    pub constraint: Constraint,
    pub prices: Rates,
}

#[derive(Default, Clone, Copy)]
pub(crate) enum Constraint {
    #[default]
    Always,
    From(OffsetDateTime),
    Daily,
}

impl Constraint {
    pub fn active(self, at: OffsetDateTime) -> bool {
        match self {
            Self::Always => true,
            Self::From(start) => start <= at,
            Self::Daily => false,
        }
    }
}

impl<'de> Deserialize<'de> for Constraint {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged, deny_unknown_fields)]
        enum Wire {
            Date {
                start_date: String,
            },
            Daily {
                start_time: String,
                end_time: String,
            },
        }

        match Option::<Wire>::deserialize(deserializer)? {
            None => Ok(Self::Always),
            Some(Wire::Date { start_date }) => Date::parse(&start_date, &Iso8601::DATE)
                .map(|date| Self::From(date.midnight().assume_utc()))
                .map_err(de::Error::custom),
            Some(Wire::Daily {
                start_time,
                end_time,
            }) => {
                for time in [start_time, end_time] {
                    let timestamp = format!("2000-01-01T{time}");
                    if OffsetDateTime::parse(&timestamp, &Iso8601::DEFAULT).is_err() {
                        PrimitiveDateTime::parse(&timestamp, &Iso8601::DEFAULT)
                            .map_err(de::Error::custom)?;
                    }
                }
                Ok(Self::Daily)
            }
        }
    }
}

pub(crate) type Rates = UniqueMap<Rate>;

// Preserve JSON scalar lexemes and reject duplicate keys before they can change precedence.
pub(crate) struct UniqueMap<T>(pub BTreeMap<String, T>);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for UniqueMap<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> de::Visitor<'de> for Visitor<T> {
            type Value = UniqueMap<T>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an object with unique keys")
            }
            fn visit_map<M: de::MapAccess<'de>>(
                self,
                mut object: M,
            ) -> Result<Self::Value, M::Error> {
                let mut map = BTreeMap::new();
                while let Some((key, value)) = object.next_entry()? {
                    if map.insert(key, value).is_some() {
                        return Err(de::Error::custom("duplicate key"));
                    }
                }
                Ok(UniqueMap(map))
            }
        }
        deserializer.deserialize_map(Visitor(std::marker::PhantomData))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Rate {
    pub base: NonNegativeDecimal,
    pub steps: Vec<(u64, NonNegativeDecimal)>,
}

impl<'de> Deserialize<'de> for Rate {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Tiered<'a> {
            #[serde(borrow)]
            base: &'a RawValue,
            #[serde(borrow)]
            tiers: Vec<Step<'a>>,
        }

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Step<'a> {
            start: u64,
            #[serde(borrow)]
            price: &'a RawValue,
        }

        let value = <&RawValue>::deserialize(deserializer)?.get();
        if !value.starts_with('{') {
            return Ok(Self {
                base: decimal(value).map_err(de::Error::custom)?,
                steps: Vec::new(),
            });
        }
        let tiered: Tiered = serde_json::from_str(value).map_err(de::Error::custom)?;
        let base = decimal(tiered.base.get()).map_err(de::Error::custom)?;
        let (mut start, mut price) = (None, base);
        let mut steps = Vec::new();
        for step in tiered.tiers {
            if start.is_some_and(|previous| previous >= step.start) {
                return Err(de::Error::custom("tier starts must increase strictly"));
            }
            start = Some(step.start);
            let next = decimal(step.price.get()).map_err(de::Error::custom)?;
            if price != next {
                steps.push((step.start, next));
                price = next;
            }
        }
        Ok(Self { base, steps })
    }
}

fn decimal(value: &str) -> Result<NonNegativeDecimal, CompileError> {
    const LIMIT: i32 = 128;
    let invalid = || CompileError::Malformed("invalid or unrepresentable decimal price");
    // serde_json already validated the number grammar; reject non-numbers, signed zero and
    // unbounded mantissas/exponents before allocating space for expansion.
    if value.len() > 128 || !value.starts_with(|c: char| c.is_ascii_digit()) {
        return Err(invalid());
    }
    let (mantissa, exponent) = value.split_once(['e', 'E']).unwrap_or((value, "0"));
    let exponent: i32 = exponent.parse().map_err(|_| invalid())?;
    if !(-LIMIT..=LIMIT).contains(&exponent) {
        return Err(invalid());
    }
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() {
        return "0".parse().map_err(|_| invalid());
    }
    let significant = digits.trim_end_matches('0');
    let scale = i32::try_from(fraction.len()).map_err(|_| invalid())?
        - exponent
        - i32::try_from(digits.len() - significant.len()).map_err(|_| invalid())?;
    let len = i32::try_from(significant.len()).map_err(|_| invalid())?;
    let expanded = if scale <= 0 && len - scale <= 29 {
        format!("{significant}{}", "0".repeat(scale.unsigned_abs() as usize))
    } else if (1..=28).contains(&scale) && len <= 29 {
        let scale = usize::try_from(scale).map_err(|_| invalid())?;
        if let Some(point) = significant
            .len()
            .checked_sub(scale)
            .filter(|&point| point > 0)
        {
            format!("{}.{}", &significant[..point], &significant[point..])
        } else {
            format!("0.{}{significant}", "0".repeat(scale - significant.len()))
        }
    } else {
        return Err(invalid());
    };
    expanded.parse().map_err(|_| invalid())
}
