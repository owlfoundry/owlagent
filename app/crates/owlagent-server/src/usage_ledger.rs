//! Latest-revision accounting facts, independent of Run display retention.
use crate::http::{ApiResult, Shared, fail};
use anyhow::{Context, Result};
use axum::{
    Json,
    extract::{Query, State},
    http::StatusCode,
};
use owlagent::core::{ContributionKey, ModelCostQuote, Usage};
use owlagent_protocol::{DailyUsage, ModelUsage, ProjectUsage, UsageLedger, UsageTotals};
use rusqlite::{Connection, params};
use serde::Deserialize;
use std::collections::BTreeMap;
use time::{Date, Duration, OffsetDateTime};

#[derive(Clone)]
pub(crate) struct Attribution {
    pub day_utc: String,
    pub project: Option<String>,
    pub actor: &'static str,
    pub kind: &'static str,
}

impl Attribution {
    pub fn run(db: &Connection, writer: &str, inline: bool) -> Result<Self> {
        Ok(db.query_row(
            "SELECT substr(r.started_at,1,10),c.project_id,t.kind,r.purpose FROM runs r
             JOIN threads t USING(thread_id) JOIN thread_configs c USING(thread_id) WHERE run_id=?",
            [writer],
            |row| {
                Ok(Self {
                    day_utc: row.get(0)?,
                    project: row.get(1)?,
                    actor: if inline || row.get_ref(2)?.as_str()? == "async_child" {
                        "subagent"
                    } else {
                        "root"
                    },
                    kind: if row.get_ref(3)?.as_str()? == "manual_compact" {
                        "compaction"
                    } else {
                        "chat"
                    },
                })
            },
        )?)
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Valuation<'a> {
    pub amount: Option<(&'a str, &'a str)>,
    pub status: &'a str,
}

pub(crate) struct Fact<'a> {
    pub writer: &'a str,
    pub provider: &'a str,
    pub model: &'a str,
    pub revision: u64,
    pub counts: Usage,
}

impl Fact<'_> {
    pub fn publish_quote(
        &self,
        db: &Connection,
        at: &Attribution,
        key: &ContributionKey,
        quote: &ModelCostQuote,
    ) -> Result<()> {
        let (status, amount) = match quote {
            ModelCostQuote::Applied {
                amount, currency, ..
            } => ("applied", Some((amount.to_string(), currency.as_str()))),
            ModelCostQuote::Estimated {
                amount, currency, ..
            } => ("estimated", Some((amount.to_string(), currency.as_str()))),
            ModelCostQuote::Declined { .. } => ("declined", None),
            ModelCostQuote::Failed { .. } => ("failed", None),
            ModelCostQuote::Disabled => ("disabled", None),
            ModelCostQuote::NotReached => ("not_reached", None),
        };
        self.publish(
            db,
            at,
            key.usage_id.as_str(),
            &serde_json::to_string(&(key.record_id.as_str(), key.response_ordinal))?,
            Valuation {
                amount: amount
                    .as_ref()
                    .map(|(value, currency)| (value.as_str(), *currency)),
                status,
            },
        )
    }

    pub fn publish(
        &self,
        db: &Connection,
        at: &Attribution,
        usage_id: &str,
        contribution_key: &str,
        valuation: Valuation<'_>,
    ) -> Result<()> {
        db.execute(
            "INSERT INTO usage_facts(usage_id,contribution_key,revision,writer_run,day_utc,project_id,
              provider,model,kind,actor,input_tokens,output_tokens,cache_read,cache_write,reasoning,amount,currency,valuation)
             VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
             ON CONFLICT(usage_id,contribution_key) DO UPDATE SET revision=excluded.revision,
                writer_run=excluded.writer_run,input_tokens=excluded.input_tokens,output_tokens=excluded.output_tokens,
                cache_read=excluded.cache_read,cache_write=excluded.cache_write,reasoning=excluded.reasoning,
                amount=excluded.amount,currency=excluded.currency,valuation=excluded.valuation
             WHERE excluded.revision > usage_facts.revision",
            params![usage_id, contribution_key, self.revision, self.writer, at.day_utc, at.project,
                self.provider, self.model, at.kind, at.actor, self.counts.input_tokens, self.counts.output_tokens,
                self.counts.cache_read_tokens, self.counts.cache_write_tokens, self.counts.reasoning_tokens,
                valuation.amount.map(|(amount, _)| amount), valuation.amount.map(|(_, currency)| currency), valuation.status],
        )?;
        Ok(())
    }
}

/// ACP's standard `used` counter is context occupancy, not cumulative input tokens.
/// Account only for explicit cumulative token telemetry and the session's reported cost.
#[derive(Default, serde::Serialize, Deserialize)]
pub(crate) struct AcpUsage {
    counters: [Option<u64>; 5],
    costs: BTreeMap<String, owlagent::core::NonNegativeDecimal>,
    sequence: u64,
}

impl AcpUsage {
    pub fn from_update(update: &serde_json::Value) -> Option<Self> {
        use owlagent::core::CurrencyCode;
        if update["sessionUpdate"] != "usage_update" {
            return None;
        }
        let counters = [
            "inputTokens",
            "outputTokens",
            "cacheReadTokens",
            "cacheWriteTokens",
            "reasoningTokens",
        ]
        .map(|key| {
            update["tokens"][key]
                .as_u64()
                .filter(|count| i64::try_from(*count).is_ok())
        });
        let mut costs = BTreeMap::new();
        let cost = &update["cost"];
        if let Some(currency) = cost["currency"]
            .as_str()
            .and_then(|s| s.parse::<CurrencyCode>().ok())
            && let Some(amount) = cost["amount"]
                .as_number()
                .map(ToString::to_string)
                .or_else(|| cost["amount"].as_str().map(str::to_owned))
                .and_then(|s| parse_acp_amount(&s))
        {
            costs.insert(currency.as_str().to_owned(), amount);
        }
        (counters.iter().any(Option::is_some) || !costs.is_empty()).then_some(Self {
            counters,
            costs,
            sequence: 0,
        })
    }

    pub fn record(
        self,
        db: &Connection,
        thread: &str,
        session: &str,
        run: &str,
        effective_model: Option<&str>,
    ) -> Result<()> {
        use owlagent::core::NonNegativeDecimal;
        let (state, agent, model): (String, String, Option<String>) = db.query_row(
            "SELECT a.usage_high_water_json, a.agent_id, c.default_model_id FROM acp_sessions a
             JOIN thread_configs c USING(thread_id) WHERE a.thread_id=? AND a.peer_session_id=?",
            params![thread, session],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        let mut state: Self = if state == "{}" {
            Self::default()
        } else {
            serde_json::from_str(&state)?
        };
        let delta: [Option<u64>; 5] = std::array::from_fn(|i| {
            let value = self.counters[i]?;
            let previous = state.counters[i];
            let delta = value.checked_sub(previous.unwrap_or_default())?;
            state.counters[i] = Some(value);
            (previous.is_none() || delta != 0).then_some(delta)
        });
        let mut charge = None;
        // One currency per observation; the saved snapshot retains independent high-water marks.
        for (currency, current) in self.costs {
            let previous = state.costs.get(&currency).copied();
            if previous.is_none_or(|previous| current > previous) {
                let diff = current
                    .as_decimal()
                    .checked_sub(
                        previous.map_or_else(Default::default, NonNegativeDecimal::as_decimal),
                    )
                    .context("ACP session cost delta is not representable")?;
                charge = Some((NonNegativeDecimal::new(diff)?.to_string(), currency.clone()));
                state.costs.insert(currency, current);
            }
        }
        let [
            input_tokens,
            output_tokens,
            cache_read_tokens,
            cache_write_tokens,
            reasoning_tokens,
        ] = delta;
        if charge.is_none() && delta.iter().all(Option::is_none) {
            return Ok(());
        }
        state.sequence = state
            .sequence
            .checked_add(1)
            .context("ACP usage sequence exhausted")?;
        let at = Attribution::run(db, run, false)?;
        Fact {
            writer: run,
            provider: "acp",
            model: effective_model.or(model.as_deref()).unwrap_or(&agent),
            revision: 1,
            counts: Usage {
                input_tokens,
                output_tokens,
                cache_read_tokens,
                cache_write_tokens,
                reasoning_tokens,
                ..Usage::default()
            },
        }
        .publish(
            db,
            &at,
            run,
            &format!("acp:{}", state.sequence),
            Valuation {
                amount: charge
                    .as_ref()
                    .map(|(amount, currency)| (amount.as_str(), currency.as_str())),
                status: if charge.is_some() {
                    "reported"
                } else {
                    "unmeasured"
                },
            },
        )?;
        db.execute("UPDATE acp_sessions SET usage_high_water_json=? WHERE thread_id=? AND peer_session_id=?",
            params![serde_json::to_string(&state)?, thread, session])?;
        Ok(())
    }
}

fn parse_acp_amount(value: &str) -> Option<owlagent::core::NonNegativeDecimal> {
    if value.len() > 64 {
        return None;
    }
    let Some((mantissa, exp)) = value.split_once(['e', 'E']) else {
        return value.parse().ok();
    };
    let exp = exp.parse::<i32>().ok()?;
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let point = i32::try_from(whole.len()).ok()?.checked_add(exp)?;
    if !(-28..=29).contains(&point) {
        return None;
    }
    let exact = if point <= 0 {
        format!("0.{}{digits}", "0".repeat(usize::try_from(-point).ok()?))
    } else {
        let point = usize::try_from(point).ok()?;
        if point >= digits.len() {
            format!("{digits}{}", "0".repeat(point - digits.len()))
        } else {
            format!("{}.{}", &digits[..point], &digits[point..])
        }
    };
    exact.parse().ok()
}

pub(crate) const DAILY_SQL: &str = "SELECT day_utc,project_id,provider,model,kind,actor,
    input_tokens,output_tokens,cache_read,cache_write,reasoning,amount,currency FROM usage_facts
    WHERE day_utc>=?1 AND day_utc<=?2 AND (?3 IS NULL OR project_id=?3)
    ORDER BY day_utc,project_id,provider,model,actor,kind";

#[derive(Deserialize)]
pub(crate) struct Filter {
    days: Option<u16>,
    project_id: Option<String>,
}

pub(crate) async fn get(
    State(app): State<Shared>,
    Query(filter): Query<Filter>,
) -> ApiResult<Json<UsageLedger>> {
    let days = filter.days.unwrap_or(30);
    if !matches!(days, 7 | 30 | 90) {
        return Err(fail(StatusCode::UNPROCESSABLE_ENTITY).into());
    }
    let today = OffsetDateTime::now_utc().date();
    Ok(Json(
        app.db
            .read(move |db| summarize(db, today, days, filter.project_id.as_deref()))
            .await?,
    ))
}

struct Measurement {
    usage: Usage,
    charge: Option<(String, String)>,
}

impl Measurement {
    fn add_to(&self, totals: &mut UsageTotals) -> Result<()> {
        totals.contributions += 1;
        for (total, value) in [
            (&mut totals.input_tokens, self.usage.input_tokens),
            (&mut totals.output_tokens, self.usage.output_tokens),
            (&mut totals.cache_read_tokens, self.usage.cache_read_tokens),
            (
                &mut totals.cache_write_tokens,
                self.usage.cache_write_tokens,
            ),
            (&mut totals.reasoning_tokens, self.usage.reasoning_tokens),
        ] {
            if let Some(value) = value {
                *total = Some(
                    total
                        .unwrap_or_default()
                        .checked_add(value)
                        .context("usage total overflow")?,
                );
            }
        }
        if let Some((amount, currency)) = &self.charge {
            let sum = totals
                .currency_totals
                .entry(currency.clone())
                .or_insert_with(|| "0".into());
            *sum = add_decimal(sum, amount)?;
        } else {
            totals.unvalued_contributions += 1;
        }
        Ok(())
    }
}

fn summarize(
    db: &Connection,
    today: Date,
    days: u16,
    project: Option<&str>,
) -> Result<UsageLedger> {
    let start = today - Duration::days(i64::from(days - 1));
    let mut daily: BTreeMap<_, UsageTotals> = (0..days)
        .map(|n| {
            (
                (start + Duration::days(i64::from(n))).to_string(),
                UsageTotals::default(),
            )
        })
        .collect();
    let mut projects = BTreeMap::new();
    let mut models = BTreeMap::new();
    let mut ledger = UsageLedger {
        daily: Vec::new(),
        by_project: Vec::new(),
        by_model: Vec::new(),
        root: UsageTotals::default(),
        subagent: UsageTotals::default(),
        by_kind: [
            "chat",
            "input_prediction",
            "title",
            "compaction",
            "memory_organize",
        ]
        .into_iter()
        .map(|kind| (kind.to_owned(), UsageTotals::default()))
        .collect(),
        totals: UsageTotals::default(),
    };
    let mut statement = db.prepare_cached(DAILY_SQL)?;
    let mut rows = statement.query(params![start.to_string(), today.to_string(), project])?;
    while let Some(row) = rows.next()? {
        let day = row.get_ref(0)?.as_str()?;
        let kind = row.get_ref(4)?.as_str()?;
        let actor = row.get_ref(5)?.as_str()?;
        let measured = Measurement {
            usage: Usage {
                input_tokens: row.get(6)?,
                output_tokens: row.get(7)?,
                cache_read_tokens: row.get(8)?,
                cache_write_tokens: row.get(9)?,
                reasoning_tokens: row.get(10)?,
                ..Usage::default()
            },
            charge: row.get::<_, Option<String>>(11)?.zip(row.get(12)?),
        };
        for total in [
            &mut ledger.totals,
            daily.get_mut(day).context("usage fact has invalid day")?,
            projects
                .entry(row.get::<_, Option<String>>(1)?)
                .or_default(),
            models
                .entry((row.get::<_, String>(2)?, row.get::<_, String>(3)?))
                .or_default(),
            ledger
                .by_kind
                .get_mut(kind)
                .context("usage fact has invalid kind")?,
            if actor == "subagent" {
                &mut ledger.subagent
            } else {
                &mut ledger.root
            },
        ] {
            measured.add_to(total)?;
        }
    }
    ledger.daily = daily
        .into_iter()
        .map(|(day_utc, totals)| DailyUsage { day_utc, totals })
        .collect();
    ledger.by_project = projects
        .into_iter()
        .map(|(project_id, totals)| ProjectUsage { project_id, totals })
        .collect();
    ledger.by_model = models
        .into_iter()
        .map(|((provider, model), totals)| ModelUsage {
            provider,
            model,
            totals,
        })
        .collect();
    Ok(ledger)
}

// Add aligned base-ten digits. An aggregate is not limited to the SDK's per-charge decimal width.
fn add_decimal(lhs: &str, rhs: &str) -> Result<String> {
    fn parts(value: &str) -> Result<(&[u8], &[u8])> {
        let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
        anyhow::ensure!(
            !whole.is_empty()
                && whole
                    .bytes()
                    .chain(fraction.bytes())
                    .all(|b| b.is_ascii_digit()),
            "invalid usage amount"
        );
        Ok((whole.as_bytes(), fraction.as_bytes()))
    }
    let (a, af) = parts(lhs)?;
    let (b, bf) = parts(rhs)?;
    let scale = af.len().max(bf.len());
    let whole = a.len().max(b.len());
    let mut carry = 0;
    let mut digits = Vec::with_capacity(whole + scale + 2);
    for i in (0..scale).rev() {
        let sum = af.get(i).copied().unwrap_or(b'0') - b'0' + bf.get(i).copied().unwrap_or(b'0')
            - b'0'
            + carry;
        digits.push(sum % 10 + b'0');
        carry = sum / 10;
    }
    if scale > 0 {
        digits.push(b'.');
    }
    for i in 0..whole {
        let digit = |value: &[u8]| {
            value
                .len()
                .checked_sub(i + 1)
                .map_or(0, |index| value[index] - b'0')
        };
        let sum = digit(a) + digit(b) + carry;
        digits.push(sum % 10 + b'0');
        carry = sum / 10;
    }
    if carry > 0 {
        digits.push(carry + b'0');
    }
    digits.reverse();
    Ok(String::from_utf8(digits)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_decimals_never_round() {
        assert_eq!(add_decimal("0.1", "0.002").unwrap(), "0.102");
        assert_eq!(
            add_decimal("99999999999999999999999999999.99", "0.01").unwrap(),
            "100000000000000000000000000000.00"
        );
    }

    #[test]
    fn revised_fact_replaces_snapshot_and_day_stays_stable() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut db = Connection::open(dir.path().join("state.db"))?;
        crate::migrations::apply(&mut db)?;
        let today = Date::from_calendar_date(2026, time::Month::December, 30)?;
        let mut attribution = Attribution {
            day_utc: "2026-12-29".into(),
            project: Some("p".into()),
            kind: "chat",
            actor: "root",
        };
        let mut fact = Fact {
            writer: "r1",
            provider: "p1",
            model: "m1",
            revision: 1,
            counts: Usage {
                input_tokens: Some(1),
                ..Usage::default()
            },
        };
        fact.publish(
            &db,
            &attribution,
            "usage",
            "key",
            Valuation {
                amount: Some(("1.05", "USD")),
                status: "applied",
            },
        )?;
        fact.revision = 2;
        fact.counts.input_tokens = Some(20);
        fact.writer = "r2";
        attribution.day_utc = today.to_string();
        fact.publish(
            &db,
            &attribution,
            "usage",
            "key",
            Valuation {
                amount: None,
                status: "declined",
            },
        )?;
        let summary = summarize(&db, today, 7, Some("p"))?;
        assert_eq!(summary.daily.len(), 7);
        assert_eq!(summary.daily[6].totals.contributions, 0);
        assert_eq!(summary.daily[5].totals.input_tokens, Some(20));
        assert_eq!(summary.root.unvalued_contributions, 1);
        assert!(summary.totals.currency_totals.is_empty());
        assert_eq!(
            summarize(&db, today, 7, Some("other"))?
                .totals
                .contributions,
            0
        );
        Ok(())
    }
}
