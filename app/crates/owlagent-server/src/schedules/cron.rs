//! Numeric Vixie cron, evaluated on constant-offset IANA timezone intervals.
use anyhow::{Context, Result, ensure};
use jiff::{
    Timestamp, civil,
    tz::{AmbiguousOffset, TimeZone},
};

#[derive(Clone, Copy)]
struct Field {
    bits: u64,
    wildcard: bool,
}
impl Field {
    fn parse(text: &str, min: u8, max: u8, sunday: bool) -> Result<Self> {
        fn number(text: &str) -> Result<u8> {
            ensure!(
                !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()),
                "expected a numeric cron field"
            );
            Ok(text.parse()?)
        }
        let mut bits = 0;
        for term in text.split(',') {
            let (range, step) = match term.split_once('/') {
                Some((range, step)) => {
                    let step = number(step)?;
                    ensure!(step != 0, "cron step must be positive");
                    (range, step)
                }
                None => (term, 1),
            };
            let (first, last) = if range == "*" {
                (min, max)
            } else if let Some((lo, hi)) = range.split_once('-') {
                (number(lo)?, number(hi)?)
            } else {
                ensure!(
                    !term.contains('/'),
                    "cron step requires a range or wildcard"
                );
                let n = number(range)?;
                (n, n)
            };
            ensure!(
                first >= min && first <= last && last <= max,
                "cron field out of range"
            );
            for n in (first..=last).step_by(usize::from(step)) {
                bits |= 1 << if sunday && n == 7 { 0 } else { n };
            }
        }
        Ok(Self {
            bits,
            wildcard: text.starts_with('*'),
        })
    }

    fn has(self, n: i8) -> bool {
        self.bits & (1 << n) != 0
    }

    fn from(self, min: i8) -> impl Iterator<Item = i8> {
        let mut bits = self.bits & (u64::MAX << min);
        std::iter::from_fn(move || {
            if bits == 0 {
                return None;
            }
            let n = i8::try_from(bits.trailing_zeros()).expect("bit index");
            bits &= bits - 1;
            Some(n)
        })
    }
}

pub(super) struct Cron {
    minute: Field,
    hour: Field,
    dom: Field,
    month: Field,
    dow: Field,
    zone: TimeZone,
}
impl Cron {
    pub fn parse(expr: &str, timezone: &str) -> Result<Self> {
        ensure!(
            expr.len() <= 256 && timezone.len() <= 128,
            "cron specification is too long"
        );
        let fields = expr.split_ascii_whitespace().collect::<Vec<_>>();
        let [m, h, dom, mon, dow] = fields.as_slice() else {
            anyhow::bail!("cron requires five fields")
        };
        Ok(Self {
            minute: Field::parse(m, 0, 59, false)?,
            hour: Field::parse(h, 0, 23, false)?,
            dom: Field::parse(dom, 1, 31, false)?,
            month: Field::parse(mon, 1, 12, false)?,
            dow: Field::parse(dow, 0, 7, true)?,
            zone: TimeZone::get(timezone).context("unknown IANA timezone")?,
        })
    }

    pub fn next(&self, after: i64) -> Result<Option<i64>> {
        let mut start =
            Timestamp::from_second(after.checked_add(1).context("cron timestamp overflow")?)?;
        let end = Timestamp::from_second(after + 8 * 366 * 86_400)?;
        while start < end {
            let until = self
                .zone
                .following(start)
                .next()
                .map_or(end, |t| t.timestamp().min(end));
            let offset = self.zone.to_offset(start);
            let first = offset.to_datetime(start);
            let last = offset.to_datetime(until);
            for day in first
                .date()
                .series(jiff::Span::new().days(1))
                .take_while(|d| *d <= last.date())
            {
                let dom = self.dom.has(day.day());
                let dow = self.dow.has(day.weekday().to_sunday_zero_offset());
                let date_match = if self.dom.wildcard || self.dow.wildcard {
                    dom && dow
                } else {
                    dom || dow
                };
                if !self.month.has(day.month()) || !date_match {
                    continue;
                }
                let same_day = day == first.date();
                for hour in self.hour.from(if same_day { first.hour() } else { 0 }) {
                    let minute = if same_day && hour == first.hour() {
                        first.minute() + i8::from(first.second() != 0)
                    } else {
                        0
                    };
                    for minute in self.minute.from(minute) {
                        let time = day.to_datetime(civil::Time::new(hour, minute, 0, 0)?);
                        let instant = offset.to_timestamp(time)?;
                        if instant >= until {
                            break;
                        }
                        // Process the two sides of a fold in UTC order; this interval owns only its offset.
                        if !matches!(
                            self.zone.to_ambiguous_zoned_datetime(time).offset(),
                            AmbiguousOffset::Gap { .. }
                        ) {
                            return Ok(Some(instant.as_second()));
                        }
                    }
                }
            }
            start = until;
        }
        Ok(None)
    }
}

#[test]
fn gap_and_both_folds_are_evaluated_in_instant_order() -> Result<()> {
    fn ts(s: &str) -> i64 {
        s.parse::<Timestamp>().unwrap().as_second()
    }
    let spring = Cron::parse("30 2 * * *", "America/New_York")?;
    assert_eq!(
        spring.next(ts("2026-03-08T00:00:00Z"))?,
        Some(ts("2026-03-09T06:30:00Z"))
    );
    let fall = Cron::parse("0,30 1 * * *", "America/New_York")?;
    let mut now = ts("2026-11-01T04:00:00Z");
    for expected in ["05:00", "05:30", "06:00", "06:30"] {
        now = fall.next(now)?.unwrap();
        assert_eq!(now, ts(&format!("2026-11-01T{expected}:00Z")));
    }
    Ok(())
}

#[test]
fn day_fields_follow_vixie_or_semantics() -> Result<()> {
    let cron = Cron::parse("0 0 13 * 5", "UTC")?;
    let after = "2026-02-01T00:00:00Z".parse::<Timestamp>()?;
    assert_eq!(
        cron.next(after.as_second())?,
        Some("2026-02-06T00:00:00Z".parse::<Timestamp>()?.as_second())
    );
    for expression in [
        "0 0 * * MON",
        "0 0 * *",
        "+1 * * * *",
        "*/0 * * * *",
        "1/2 * * * *",
    ] {
        assert!(Cron::parse(expression, "UTC").is_err(), "{expression}");
    }
    Ok(())
}
