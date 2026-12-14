//! Parsing of [CF-convention] time `units` strings.
//!
//! NetCDF and other CF-compliant datasets encode time as plain numbers (e.g.
//! `0, 1, 2`) plus a `units` string describing how to interpret them, such as
//! `"days since 1970-01-01"`. Decoding such a variable into absolute instants
//! requires two pieces of information:
//!
//! * a **reference epoch** — the `since <date>` part, the instant the count
//!   starts from; and
//! * a **unit** — the leading word (`seconds`, `days`, `weeks`, …) the numeric
//!   values are measured in.
//!
//! [`parse_cf_time`] extracts both and returns them as a
//! ([`hifitime::Epoch`], [`hifitime::Unit`]) pair. A caller decodes an
//! individual value `v` with `epoch + v * unit`.
//!
//! # Calendars
//!
//! CF datasets may declare a `calendar` attribute. This module supports the
//! two proleptic calendars that share the modern Gregorian/Julian month
//! structure:
//!
//! * **Gregorian** (the CF default, also accepted as `None`, and via the CF
//!   synonyms `standard` and `proleptic_gregorian`) — handled by
//!   `parse_cf_time_epoch_gregorian`, which parses the reference date with
//!   [`Epoch::from_str`].
//! * **Julian** — handled by `parse_cf_time_epoch_julian`, which resolves the
//!   reference date through the [`julian`] crate and converts it via its
//!   [Julian Day Number]. Because a Julian Day Number rolls over at *noon*, the
//!   integer JDN corresponds to 12:00 and midnight is half a day earlier; the
//!   function accounts for this offset.
//!
//! Calendar names are matched case-insensitively. Other calendars (`noleap`,
//! `360_day`, …) are rejected with an error.
//!
//! # Supported `units` syntax
//!
//! Both parsers expect `<unit> since <date>[ <time>]`:
//!
//! * `<unit>` is one of `seconds`, `milliseconds`, `microseconds`,
//!   `nanoseconds`, `minutes`, `hours`, `days`, or `weeks`, in any case, in
//!   the singular or plural, or a common abbreviation (see `extract_units`).
//! * `<date>` is `[-]Y-M-D`; the optional `<time>` is `H:M[:S[.f]]`, separated
//!   by a space or `T`. An optional zone follows: `Z`, `UTC` or a `[+-]H[[:]MM]`
//!   offset. The parsers convert the time and the offset to UTC.
//!
//! Examples: `"seconds since 1970-01-01"`, `"days since 1950-01-01T00:00:00"`,
//! `"days since -4713-01-01T00:00:00Z"`.
//!
//! [CF-convention]: https://cfconventions.org/cf-conventions/cf-conventions.html#time-coordinate
//! [Julian Day Number]: https://en.wikipedia.org/wiki/Julian_day

use std::str::FromStr;
use std::sync::LazyLock;

use hifitime::{Epoch, Unit};
use regex::Regex;

use crate::error::{CommonError, Result};

/// The patterns below, compiled once for the process.
///
/// They are constants, and building one costs far more than matching it. A
/// reader calls [`parse_cf_time`] once per time variable per file, so a
/// collection of a few thousand files rebuilt them tens of thousands of times:
/// on one CORA year that was **8.9% of the whole query**, spent in
/// `regex::Regex::new` and nothing else.
///
/// The patterns compile unconditionally, so `expect` here is infallible — and
/// now it fails at first use rather than on every call.
mod patterns {
    use super::{LazyLock, Regex};

    /// `since <date>[ T]<time>[ <zone>]`. The `H:M[:S[.f]]` part and the zone
    /// are optional. The zone is `Z`, `UTC` or a `[+-]H[[:]MM]` offset.
    /// Examples:
    ///   `days since 1950-01-01`
    ///   `days since 2000-01-01 12:00:00`
    ///   `days since -4713-01-01T00:00:00Z`
    ///   `seconds since 1992-10-8 15:15:42.5 -6:00`
    pub(super) static EPOCH: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?i)since\s+(?P<date>(?P<year>-?\d{1,4})-(?P<month>\d{1,2})-(?P<day>\d{1,2}))(?:(?:T|\s+)(?P<hour>\d{1,2}):(?P<minute>\d{1,2})(?::(?P<second>\d{1,2}(?:\.\d+)?))?)?(?:\s*(?:(?P<utc>Z|UTC)|(?P<tz_sign>[+-])(?P<tz_hour>\d{1,2})(?::?(?P<tz_minute>\d{2}))?))?",
        )
        .expect("static CF-time epoch regex must compile")
    });

    /// The leading unit word, as in `seconds since` or `Day since`.
    pub(super) static UNIT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)^\s*(?P<units>\w+)\s+since\b")
            .expect("static CF-time unit regex must compile")
    });
}

/// The nanosecond timestamp of a CF value that is not a time.
///
/// A CF time variable is numbers plus a rule for turning them into instants.
/// NaN and the infinities have no instant to turn into, and `hifitime` refuses
/// them by *panicking* rather than erroring, so they need an answer of their own
/// before they reach it.
///
/// The value is unreachable as a real date — `i64::MIN` nanoseconds before 1970
/// is the year -292277 — so nothing a file could legitimately hold collides with
/// it. A reader reports it as its fill value when the file declares none, and
/// that is what makes such a cell arrive at a query as null rather than as that
/// date.
///
/// It lives here so every reader agrees on it. netCDF and Zarr both decode CF
/// time and both need it.
pub const NO_TIME_NANOS: i64 = i64::MIN;

/// The linear map from a CF offset to a Unix nanosecond timestamp.
///
/// A CF time variable is numbers plus a `units` string, and that string fixes
/// one epoch and one unit for the whole variable. Resolving them per value costs
/// a calendar conversion each time and produces the same two constants every
/// time. Building this once and calling [`nanos`](Self::nanos) per value turns
/// that into a multiply and an add.
///
/// It is worth the type. Decoding a CF variable value-by-value through
/// `hifitime::Epoch + Duration` was measured at **16.8% of a CORA query**, with
/// `Epoch::to_time_scale` the single hottest named frame in the profile.
///
/// # Precision
///
/// The constants are integers, and so is the whole-unit part of the arithmetic.
/// That makes this *more* exact than the code it replaces, not less: the old
/// path went through `Epoch::to_unix(Unit::Nanosecond)`, an `f64`, and
/// nanoseconds since 1970 for a recent date need about 61 bits — more than an
/// `f64`'s 53, so it resolved them only to about 256 ns.
///
/// Only the sub-unit remainder is left to floating point, where it is small and
/// the arithmetic is accurate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CfScale {
    /// The reference epoch, as Unix nanoseconds.
    epoch_nanos: i64,
    /// Nanoseconds in one of the variable's units. Every CF unit — second,
    /// millisecond, minute, hour, day, week — is a whole number of them.
    unit_nanos: i64,
}

impl CfScale {
    /// Resolve `epoch` and `unit` into the two constants a value needs.
    pub fn new(epoch: Epoch, unit: Unit) -> Self {
        Self {
            epoch_nanos: epoch.to_unix_duration().total_nanoseconds() as i64,
            unit_nanos: (1.0 * unit).total_nanoseconds() as i64,
        }
    }

    /// The Unix nanosecond timestamp of `offset`, or `None` when it is not a
    /// time.
    ///
    /// NaN and the infinities have no instant to become. They are a caller's to
    /// name — a CF variable marks its gaps with a fill value, and a decoder
    /// substitutes that — so they come back as `None` rather than as some
    /// sentinel chosen here.
    ///
    /// The offset is split so the large part stays exact. `offset * unit_nanos`
    /// in floating point would reach ~1e18 for a modern date and lose the low
    /// hundreds of nanoseconds; the whole units multiply as integers instead,
    /// and only the fraction of a unit goes through `f64`.
    pub fn nanos(&self, offset: f64) -> Option<i64> {
        if !offset.is_finite() {
            return None;
        }
        let whole = offset.trunc();
        let fraction = offset - whole;
        Some(
            self.epoch_nanos
                .saturating_add((whole as i64).saturating_mul(self.unit_nanos))
                .saturating_add((fraction * self.unit_nanos as f64) as i64),
        )
    }
}

/// Parse a CF time `units` string into a reference epoch and unit.
///
/// This is the entry point of the module: it dispatches on the optional CF
/// `calendar` attribute and delegates to the matching calendar-specific parser.
/// See the [module documentation](self) for the accepted `units` syntax.
///
/// # Arguments
///
/// * `units` — a CF units string of the form `<unit> since <date>`, e.g.
///   `"days since 1970-01-01"`.
/// * `calendar` — the CF `calendar` attribute, matched case-insensitively.
///   `gregorian`, `standard`, `proleptic_gregorian`, or `None` select the
///   Gregorian calendar (the CF default); `julian` selects the Julian calendar.
///
/// # Returns
///
/// On success, the reference [`Epoch`] together with the [`Unit`] the numeric
/// time values are expressed in. A value `v` is then decoded as
/// `epoch + v * unit`.
///
/// # Errors
///
/// Returns `Err` if the `calendar` is unsupported, the reference date cannot be
/// parsed, or the time unit is missing or unrecognised.
pub fn parse_cf_time(units: &str, calendar: Option<&str>) -> Result<(Epoch, Unit)> {
    // CF calendar names are case-insensitive.
    match calendar.map(str::to_ascii_lowercase).as_deref() {
        // The Gregorian calendar is the default when no calendar is specified.
        // `standard` and `proleptic_gregorian` are CF synonyms handled the same
        // way (hifitime parses dates on the proleptic Gregorian calendar).
        Some("gregorian") | Some("standard") | Some("proleptic_gregorian") | None => {
            parse_cf_time_epoch_gregorian(units)
        }
        Some("julian") => parse_cf_time_epoch_julian(units),
        // Report the original (un-lowercased) spelling in the error. The
        // `expect` is infallible: this arm is only reached when `calendar` is
        // `Some(_)`.
        Some(_) => {
            let calendar = calendar.expect("calendar matched Some(_)");
            tracing::warn!(calendar, units, "unsupported CF calendar");
            Err(CommonError::CfTime(format!(
                "Unsupported calendar: {calendar}"
            )))
        }
    }
}

/// Parse a CF time `units` string against the (proleptic) Gregorian calendar.
///
/// This is the CF default calendar. The reference date is read with
/// [`Epoch::from_str`], which accepts ISO-8601 / RFC-3339 forms such as
/// `1970-01-01` or `1970-01-01T00:00:00`, interpreted as UTC.
///
/// # Arguments
///
/// * `units` — a CF units string of the form `<unit> since <date>`, e.g.
///   `"seconds since 1970-01-01"` or `"days since 2000-01-01T00:00:00"`.
///
/// # Returns
///
/// On success, the reference [`Epoch`] together with the [`Unit`] the numeric
/// time values are expressed in.
///
/// # Errors
///
/// Returns `Err` if the reference date cannot be parsed, or if the leading
/// time unit is missing or unrecognised (see [`extract_units`]).
fn parse_cf_time_epoch_gregorian(units: &str) -> Result<(Epoch, Unit)> {
    let epoch = match patterns::EPOCH.captures(units) {
        Some(caps) => {
            let epoch_str = caps["date"].to_string();
            let midnight = match Epoch::from_str(&epoch_str) {
                Ok(midnight) => midnight,
                Err(e) => {
                    tracing::warn!(units, epoch = %epoch_str, error = %e, "failed to parse CF Gregorian epoch");
                    return Err(CommonError::CfTime(format!(
                        "Failed to parse epoch '{epoch_str}' from units string: {units}: {e}"
                    )));
                }
            };
            let utc_seconds =
                time_of_day_seconds(&caps, units)? - zone_offset_seconds(&caps, units)?;
            midnight + utc_seconds * Unit::Second
        }
        None => {
            return Err(CommonError::CfTime(format!(
                "Failed to parse epoch from units string: {units}"
            )));
        }
    };

    let unit = extract_units(units).ok_or_else(|| {
        CommonError::CfTime(format!(
            "Failed to extract time unit from units string: {units}"
        ))
    })?;

    Ok((epoch, unit))
}

/// Parse a CF time `units` string against the (proleptic) Julian calendar.
///
/// The reference date is resolved through the [`julian`] crate and converted to
/// a [Julian Date] via its [Julian Day Number]. Note that the `julian` crate
/// uses *astronomical* year numbering (there is a year 0), so JDN 0 falls on
/// `-4712-01-01`, not `-4713-01-01`.
///
/// Because a Julian Day Number rolls over at **noon**, the integer JDN
/// corresponds to 12:00 on the calendar day; midnight (`00:00`) is therefore
/// half a day earlier (`JD = JDN - 0.5 + time_of_day`).
///
/// # Arguments
///
/// * `units` — a CF units string of the form `<unit> since <date>[ <time>]`,
///   e.g. `"days since 1950-01-01T00:00:00"`. See the
///   [module documentation](self) for the full accepted syntax.
///
/// # Returns
///
/// On success, the reference [`Epoch`] together with the [`Unit`] the numeric
/// time values are expressed in.
///
/// # Errors
///
/// Returns `Err` if the reference date or time cannot be parsed, the date is
/// not a valid Julian-calendar date, or the time unit is missing or
/// unrecognised (see [`extract_units`]).
///
/// [Julian Date]: https://en.wikipedia.org/wiki/Julian_day
/// [Julian Day Number]: https://en.wikipedia.org/wiki/Julian_day
fn parse_cf_time_epoch_julian(units: &str) -> Result<(Epoch, Unit)> {
    let caps = patterns::EPOCH.captures(units).ok_or_else(|| {
        tracing::warn!(units, "failed to match CF Julian epoch date");
        CommonError::CfTime(format!(
            "Failed to parse Julian epoch from units string: {units}"
        ))
    })?;

    // Parse the date into year, month, day
    let mut year: i32 = caps["year"].parse().map_err(|e| {
        CommonError::CfTime(format!("Invalid year in units string: {units}. Error: {e}"))
    })?;
    let month_num: u32 = caps["month"].parse().map_err(|e| {
        CommonError::CfTime(format!(
            "Invalid month in units string: {units}. Error: {e}"
        ))
    })?;
    let month = julian::Month::try_from(month_num).map_err(|e| {
        CommonError::CfTime(format!(
            "Invalid month in units string: {units}. Error: {e:?}"
        ))
    })?;
    let day: u32 = caps["day"].parse().map_err(|e| {
        CommonError::CfTime(format!("Invalid day in units string: {units}. Error: {e}"))
    })?;

    let jul_cal = julian::Calendar::JULIAN;

    if year < 0 {
        // The `julian` crate uses astronomical year numbering, so the year 0
        // corresponds to 1 BCE, -1 to 2 BCE, etc. Adjust negative years
        // accordingly.
        year += 1;
    }

    let epoch_date = jul_cal.at_ymd(year, month, day).map_err(|e| {
        tracing::warn!(units, year, error = %e, "invalid Julian epoch date");
        CommonError::CfTime(format!(
            "Failed to parse Julian epoch date from units string: {units}. Error: {e}"
        ))
    })?;

    // The UTC time of day in seconds, from the local time and the zone offset.
    let time_seconds = time_of_day_seconds(&caps, units)? - zone_offset_seconds(&caps, units)?;

    // A Julian Day Number rolls over at *noon*, so the integer JDN corresponds
    // to 12:00 on the calendar day. Midnight (00:00) is therefore half a day
    // earlier: JD = JDN - 0.5 + time_of_day. This keeps `T12:00:00` mapping
    // exactly onto the integer JDN.
    let offset_juld = epoch_date.julian_day_number() as f64 - 0.5 + time_seconds / 86400.0;
    let base_epoch = Epoch::from_jde_utc(offset_juld);

    let unit = extract_units(units).ok_or_else(|| {
        CommonError::CfTime(format!(
            "Failed to extract time unit from units string: {units}"
        ))
    })?;

    Ok((base_epoch, unit))
}

/// Parse one optional numeric capture, or `0` when the group did not match.
fn capture_number(caps: &regex::Captures<'_>, name: &str, units: &str) -> Result<f64> {
    match caps.name(name) {
        None => Ok(0.0),
        Some(m) => m.as_str().parse::<f64>().map_err(|e| {
            CommonError::CfTime(format!("Invalid time in units string: {units}. Error: {e}"))
        }),
    }
}

/// The local time of day of an [`patterns::EPOCH`] match, in seconds.
fn time_of_day_seconds(caps: &regex::Captures<'_>, units: &str) -> Result<f64> {
    let hour = capture_number(caps, "hour", units)?;
    let minute = capture_number(caps, "minute", units)?;
    let second = capture_number(caps, "second", units)?;
    Ok(hour * 3600.0 + minute * 60.0 + second)
}

/// The zone offset east of UTC of an [`patterns::EPOCH`] match, in seconds.
fn zone_offset_seconds(caps: &regex::Captures<'_>, units: &str) -> Result<f64> {
    let Some(sign) = caps.name("tz_sign") else {
        return Ok(0.0);
    };
    let magnitude = capture_number(caps, "tz_hour", units)? * 3600.0
        + capture_number(caps, "tz_minute", units)? * 60.0;
    if sign.as_str() == "-" {
        Ok(-magnitude)
    } else {
        Ok(magnitude)
    }
}

/// Extract the time unit from a CF units string.
///
/// The match ignores case and accepts the singular, the plural and the
/// common UDUNITS abbreviations, e.g. `seconds since`, `Day since`, `hrs since`.
fn extract_units(input: &str) -> Option<hifitime::Unit> {
    let caps = patterns::UNIT.captures(input)?;
    match caps["units"].to_ascii_lowercase().as_str() {
        "second" | "seconds" | "sec" | "secs" | "s" => Some(hifitime::Unit::Second),
        "millisecond" | "milliseconds" | "msec" | "msecs" | "ms" => {
            Some(hifitime::Unit::Millisecond)
        }
        "microsecond" | "microseconds" | "usec" | "usecs" | "us" => {
            Some(hifitime::Unit::Microsecond)
        }
        "nanosecond" | "nanoseconds" | "nsec" | "nsecs" | "ns" => Some(hifitime::Unit::Nanosecond),
        "minute" | "minutes" | "min" | "mins" => Some(hifitime::Unit::Minute),
        "hour" | "hours" | "hr" | "hrs" | "h" => Some(hifitime::Unit::Hour),
        "day" | "days" | "d" => Some(hifitime::Unit::Day),
        "week" | "weeks" => Some(hifitime::Unit::Week),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Tolerance (in days) for comparing Julian Dates derived through the
    /// f64 arithmetic in the conversion chain. ~1e-6 days is well below a
    /// second.
    const JD_EPS: f64 = 1e-6;

    /// [`CfScale`] answers exactly what the per-value `hifitime` arithmetic it
    /// replaces answered.
    ///
    /// This is the guard on the optimisation. The old path built a `Duration`
    /// per value, added it to the epoch and converted the result to Unix
    /// nanoseconds; this precomputes the epoch and the unit and does a multiply
    /// and an add. The two must not disagree, because a shift here moves every
    /// timestamp beacon reads out of a netCDF file.
    ///
    /// Leap seconds are the reason this is asserted rather than assumed:
    /// `hifitime` tracks them, so `(epoch + d).to_unix()` and
    /// `epoch.to_unix() + d` could in principle differ across one. The epochs
    /// below span 1900 to 2000 and the offsets reach a century either way, which
    /// covers every leap second there has been.
    ///
    /// The offsets are scaled per unit so they stay inside a plausible range of
    /// dates. A CF variable counting *hours* does not hold 2.5 billion of them —
    /// that is the year 287,000, and the nanoseconds for it do not fit in an
    /// `i64` at all.
    #[test]
    fn the_scale_answers_what_hifitime_answered() {
        // (units, one century expressed in that unit)
        let cases = [
            ("seconds since 1950-01-01", 3.15e9),
            ("days since 1970-01-01", 36_500.0),
            ("hours since 2000-01-01T00:00:00", 876_000.0),
            ("milliseconds since 1900-01-01", 3.15e12),
            ("minutes since 1985-07-01", 52_560_000.0),
        ];

        for (units, century) in cases {
            let (epoch, unit) = parse_cf_time(units, None).expect("the units parse");
            let scale = CfScale::new(epoch, unit);

            for fraction in [0.0, 1e-9, 0.5, 0.25, -0.5, 0.001, -1.0, 1.0] {
                for span in [0.0, 1e-6, 0.01, 0.5, 1.0, -1.0] {
                    let offset = century * span + fraction;
                    let hifitime_says = (epoch + offset * unit).to_unix(Unit::Nanosecond) as i64;
                    let scale_says = scale.nanos(offset).expect("a finite offset is a time");

                    // The bound is the `f64` the old path returned. One step of
                    // it at 3e18 nanoseconds is about 700 ns, so the two cannot
                    // agree more closely than that however exact this one is —
                    // and the residue is the old path's, not this one's, which
                    // `a_zero_offset_is_exact` pins down. Anything beyond a few
                    // steps would mean the arithmetic changed.
                    let step = (hifitime_says.unsigned_abs() as f64 * f64::EPSILON).max(1.0);
                    let drift = (scale_says - hifitime_says).abs();
                    assert!(
                        drift as f64 <= 8.0 * step,
                        "{units} at offset {offset}: drifted {drift} ns, \
                         more than the {:.0} ns an f64 can resolve there",
                        8.0 * step
                    );
                }
            }
        }
    }

    /// The new arithmetic is exact where the old was not.
    ///
    /// `1950-01-01` is `-631152000000000000` Unix nanoseconds. Reached through
    /// `Epoch::to_unix(Unit::Nanosecond)` — an `f64` — it came out as
    /// `-631151999999999872`, 128 ns adrift, because the value needs 60 bits and
    /// an `f64` mantissa has 53. Integer nanoseconds have no such limit.
    #[test]
    fn a_zero_offset_is_exact() {
        let (epoch, unit) = parse_cf_time("seconds since 1950-01-01", None).unwrap();

        assert_eq!(
            CfScale::new(epoch, unit).nanos(0.0),
            Some(-631_152_000_000_000_000),
            "the epoch decodes to itself, to the nanosecond"
        );
        assert_ne!(
            epoch.to_unix(Unit::Nanosecond) as i64,
            -631_152_000_000_000_000,
            "and the path this replaces could not say so"
        );
    }

    /// A value that is not a time has no timestamp, and says so.
    ///
    /// `hifitime` panics on a non-finite `Duration` rather than refusing it, and
    /// this runs on a file's `_FillValue` while a schema is being read, so a NaN
    /// fill would take down a request that only wanted the schema.
    #[test]
    fn a_value_that_is_not_a_time_has_no_timestamp() {
        let (epoch, unit) = parse_cf_time("seconds since 1950-01-01", None).unwrap();
        let scale = CfScale::new(epoch, unit);

        assert_eq!(scale.nanos(f64::NAN), None);
        assert_eq!(scale.nanos(f64::INFINITY), None);
        assert_eq!(scale.nanos(f64::NEG_INFINITY), None);
        assert!(scale.nanos(0.0).is_some(), "zero is a time");
    }

    /// The epoch itself decodes to the epoch.
    #[test]
    fn a_zero_offset_is_the_epoch() {
        for (units, expected) in [
            ("seconds since 1970-01-01", 0i64),
            ("days since 1970-01-02", 86_400 * 1_000_000_000),
        ] {
            let (epoch, unit) = parse_cf_time(units, None).unwrap();
            assert_eq!(
                CfScale::new(epoch, unit).nanos(0.0),
                Some(expected),
                "{units}"
            );
        }
    }

    /// Julian Day Number of the calendar date the proleptic Julian calendar
    /// assigns JDN 0 (noon). The `julian` crate uses astronomical year
    /// numbering, so this is `-4712-01-01`, not `-4713-01-01`.
    fn jdn(year: i32, month: u32, day: u32) -> i32 {
        julian::Calendar::JULIAN
            .at_ymd(year, julian::Month::try_from(month).unwrap(), day)
            .unwrap()
            .julian_day_number()
    }

    #[test]
    fn julian_noon_maps_to_integer_jdn() {
        // The JDN rolls over at noon, so 12:00:00 lands exactly on the integer
        // JDN. The parser applies the conventional "no year zero" adjustment, so
        // the input -4713-01-01 maps to astronomical -4712-01-01, which has
        // JDN 0; its noon is JD 0.0.
        assert_eq!(jdn(-4712, 1, 1), 0);
        let (epoch, unit) =
            parse_cf_time("days since -4713-01-01T12:00:00", Some("julian")).unwrap();
        assert_eq!(unit, Unit::Day);
        assert!((epoch.to_jde_utc_days() - 0.0).abs() < JD_EPS);
    }

    #[test]
    fn julian_midnight_is_half_a_day_before_jdn() {
        // Midnight (00:00) precedes the integer JDN by half a day.
        let (epoch, _) = parse_cf_time("days since -4713-01-01T00:00:00", Some("julian")).unwrap();
        assert!((epoch.to_jde_utc_days() - (-0.5)).abs() < JD_EPS);
    }

    #[test]
    fn julian_epoch_one_day_later() {
        // Consecutive midnights are exactly one day apart.
        let day1 = parse_cf_time("days since -4713-01-01T00:00:00", Some("julian"))
            .unwrap()
            .0
            .to_jde_utc_days();
        let day2 = parse_cf_time("days since -4713-01-02T00:00:00", Some("julian"))
            .unwrap()
            .0
            .to_jde_utc_days();
        assert!((day2 - day1 - 1.0).abs() < JD_EPS);
    }

    #[test]
    fn julian_epoch_with_time_of_day() {
        // 06:00 is a quarter day past midnight, i.e. JDN - 0.5 + 0.25 = -0.25.
        let (epoch, _) =
            parse_cf_time("seconds since -4713-01-01T06:00:00", Some("julian")).unwrap();
        assert!((epoch.to_jde_utc_days() - (-0.25)).abs() < JD_EPS);

        // 18:00 is three quarters past midnight: JDN - 0.5 + 0.75 = 0.25.
        let (epoch, _) =
            parse_cf_time("seconds since -4713-01-01T18:00:00", Some("julian")).unwrap();
        assert!((epoch.to_jde_utc_days() - 0.25).abs() < JD_EPS);
    }

    #[test]
    fn julian_epoch_real_world_date() {
        // Cross-check against the JDN the crate computes for the same date;
        // midnight is half a day before the integer JDN.
        let (epoch, unit) =
            parse_cf_time("days since 1950-01-01T00:00:00", Some("julian")).unwrap();
        assert_eq!(unit, Unit::Day);
        let expected = jdn(1950, 1, 1) as f64 - 0.5;
        assert!((epoch.to_jde_utc_days() - expected).abs() < JD_EPS);
    }

    #[test]
    fn julian_epoch_accepts_format_variants() {
        // Date-only, space separator, and trailing `Z` should all parse to the
        // same instant.
        let baseline = parse_cf_time("days since 1950-01-01T00:00:00", Some("julian"))
            .unwrap()
            .0
            .to_jde_utc_days();

        for units in [
            "days since 1950-01-01",
            "days since 1950-01-01 00:00:00",
            "days since 1950-01-01T00:00:00Z",
        ] {
            let jd = parse_cf_time(units, Some("julian"))
                .unwrap()
                .0
                .to_jde_utc_days();
            assert!((jd - baseline).abs() < JD_EPS, "mismatch for {units}");
        }
    }

    #[test]
    fn julian_unit_is_extracted() {
        for (units, expected) in [
            ("seconds since 1950-01-01", Unit::Second),
            ("milliseconds since 1950-01-01", Unit::Millisecond),
            ("days since 1950-01-01", Unit::Day),
            ("weeks since 1950-01-01", Unit::Week),
        ] {
            let (_, unit) = parse_cf_time(units, Some("julian")).unwrap();
            assert_eq!(unit, expected, "unit mismatch for {units}");
        }
    }

    #[test]
    fn unsupported_calendar_errors() {
        let err = parse_cf_time("days since 1950-01-01", Some("noleap"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("Unsupported calendar"));
        // The original spelling is preserved in the message.
        assert!(err.contains("noleap"));
    }

    #[test]
    fn calendar_names_are_case_insensitive_with_synonyms() {
        // All of these select the Gregorian path and decode 1981-01-01 as the
        // proleptic-Gregorian reference date.
        let baseline = parse_cf_time("seconds since 1981-01-01", None)
            .unwrap()
            .0
            .to_unix_seconds();

        for cal in ["Gregorian", "GREGORIAN", "standard", "proleptic_gregorian"] {
            let (epoch, unit) = parse_cf_time("seconds since 1981-01-01", Some(cal)).unwrap();
            assert_eq!(unit, Unit::Second, "unit mismatch for calendar {cal}");
            assert_eq!(
                epoch.to_unix_seconds(),
                baseline,
                "epoch mismatch for calendar {cal}"
            );
        }

        // Julian is likewise case-insensitive.
        assert!(parse_cf_time("days since 1950-01-01", Some("JULIAN")).is_ok());
    }

    #[test]
    fn julian_missing_date_errors() {
        assert!(parse_cf_time("days since yesterday", Some("julian")).is_err());
    }

    #[test]
    fn julian_invalid_month_errors() {
        assert!(parse_cf_time("days since 1950-13-01", Some("julian")).is_err());
    }

    #[test]
    fn gregorian_is_the_default_calendar() {
        let (epoch, unit) = parse_cf_time("seconds since 1970-01-01", None).unwrap();
        assert_eq!(unit, Unit::Second);
        // Gregorian 1970-01-01 is the Unix epoch.
        assert_eq!(epoch.to_unix_seconds(), 0.0);
    }

    // ── gregorian ──────────────────────────────────────────────────────────

    #[test]
    fn gregorian_unix_epoch() {
        let (epoch, unit) = parse_cf_time_epoch_gregorian("seconds since 1970-01-01").unwrap();
        assert_eq!(unit, Unit::Second);
        assert_eq!(epoch.to_unix_seconds(), 0.0);
    }

    #[test]
    fn gregorian_known_date() {
        // 2000-01-01T00:00:00Z is 946_684_800 seconds after the Unix epoch.
        let (epoch, unit) = parse_cf_time_epoch_gregorian("days since 2000-01-01").unwrap();
        assert_eq!(unit, Unit::Day);
        assert_eq!(epoch.to_unix_seconds(), 946_684_800.0);
    }

    #[test]
    fn gregorian_accepts_explicit_time() {
        // A date-only reference and the same date at midnight resolve equally.
        let date_only = parse_cf_time_epoch_gregorian("seconds since 2000-01-01")
            .unwrap()
            .0;
        let with_time = parse_cf_time_epoch_gregorian("seconds since 2000-01-01T00:00:00")
            .unwrap()
            .0;
        assert_eq!(date_only.to_unix_seconds(), with_time.to_unix_seconds());
    }

    #[test]
    fn gregorian_extracts_each_unit() {
        for (units, expected) in [
            ("seconds since 1970-01-01", Unit::Second),
            ("milliseconds since 1970-01-01", Unit::Millisecond),
            ("microseconds since 1970-01-01", Unit::Microsecond),
            ("nanoseconds since 1970-01-01", Unit::Nanosecond),
            ("minutes since 1970-01-01", Unit::Minute),
            ("hours since 1970-01-01", Unit::Hour),
            ("days since 1970-01-01", Unit::Day),
            ("weeks since 1970-01-01", Unit::Week),
        ] {
            let (_, unit) = parse_cf_time_epoch_gregorian(units).unwrap();
            assert_eq!(unit, expected, "unit mismatch for {units}");
        }
    }

    #[test]
    fn gregorian_missing_date_errors() {
        let err = parse_cf_time_epoch_gregorian("days since yesterday")
            .unwrap_err()
            .to_string();
        assert!(err.contains("Failed to parse epoch"), "got: {err}");
    }

    #[test]
    fn gregorian_malformed_date_surfaces_underlying_error() {
        // The date matches the regex shape but is not a real calendar date, so
        // `Epoch::from_str` rejects it. The error must name the offending epoch
        // (previously this failure was silently swallowed with `.ok()`).
        let err = parse_cf_time_epoch_gregorian("days since 1970-13-45")
            .unwrap_err()
            .to_string();
        assert!(err.contains("1970-13-45"), "got: {err}");
    }

    #[test]
    fn gregorian_applies_the_time_of_day() {
        // 2000-01-01T12:00:00Z is 946_684_800 + 43_200 seconds after 1970.
        for units in [
            "days since 2000-01-01 12:00:00",
            "days since 2000-01-01T12:00:00",
            "days since 2000-01-01T12:00:00Z",
            "days since 2000-01-01 12:00",
            "days since 2000-01-01 12:00:00 UTC",
        ] {
            let (epoch, _) = parse_cf_time(units, None).unwrap();
            assert_eq!(epoch.to_unix_seconds(), 946_728_000.0, "{units}");
        }
    }

    #[test]
    fn gregorian_applies_the_zone_offset() {
        // 15:15:42.5 at -6:00 is 21:15:42.5 UTC.
        let expected = 718_502_400.0 + 21.0 * 3600.0 + 15.0 * 60.0 + 42.5;
        for units in [
            "seconds since 1992-10-08 15:15:42.5 -6:00",
            "seconds since 1992-10-08T15:15:42.5-0600",
            "seconds since 1992-10-08 15:15:42.5 -6",
        ] {
            let (epoch, _) = parse_cf_time(units, None).unwrap();
            assert!((epoch.to_unix_seconds() - expected).abs() < 1e-6, "{units}");
        }
        let (epoch, _) = parse_cf_time("hours since 2000-01-01 05:30:00 +05:30", None).unwrap();
        assert_eq!(epoch.to_unix_seconds(), 946_684_800.0);
    }

    #[test]
    fn julian_applies_the_zone_offset() {
        let utc = parse_cf_time("days since 1950-01-01T06:00:00Z", Some("julian"))
            .unwrap()
            .0;
        let east = parse_cf_time("days since 1950-01-01T08:00:00+02:00", Some("julian"))
            .unwrap()
            .0;
        assert!((utc.to_jde_utc_days() - east.to_jde_utc_days()).abs() < JD_EPS);
    }

    #[test]
    fn units_ignore_case_number_and_spacing() {
        for (units, expected) in [
            ("Days since 1970-01-01", Unit::Day),
            ("day since 1970-01-01", Unit::Day),
            ("DAYS SINCE 1970-01-01", Unit::Day),
            ("days  since  1970-01-01", Unit::Day),
            ("hour since 1970-01-01", Unit::Hour),
            ("sec since 1970-01-01", Unit::Second),
            ("hrs since 1970-01-01", Unit::Hour),
        ] {
            let (epoch, unit) = parse_cf_time(units, None).unwrap();
            assert_eq!(unit, expected, "{units}");
            assert_eq!(epoch.to_unix_seconds(), 0.0, "{units}");
        }
    }

    #[test]
    fn gregorian_unrecognised_unit_errors() {
        // The date parses, but `fortnights` is not a known unit.
        let err = parse_cf_time_epoch_gregorian("fortnights since 1970-01-01")
            .unwrap_err()
            .to_string();
        assert!(err.contains("Failed to extract time unit"), "got: {err}");
    }
}
