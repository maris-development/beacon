//! The CF decode of a NetCDF variable: fill, valid range, packing and time.

use std::sync::Arc;

use arrow::array::{Array, AsArray, Float64Array, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Float64Type, Int64Type};
use beacon_common::cf_time::parse_cf_time;
use nd_arrow_array::compute::cf::{decode_cf, is_cf_key, ADD_OFFSET, SCALE_FACTOR};
use nd_arrow_array::compute::elementwise::cast;
use nd_arrow_array::compute::time::{decode_cf_time, timestamp_type, CfTimeUnits, CALENDAR, UNITS};
use nd_arrow_array::{Attributes, NdArrowArray};

/// The decode of one variable, chosen once from its metadata.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Decode {
    /// No CF attribute: the stored values.
    None,
    /// Fill, missing value, valid range, packing: `decode_cf`.
    Cf,
    /// A CF time variable: `decode_cf_time`.
    Time,
    /// A Julian-calendar time variable: the `beacon_common::cf_time` epoch, in microseconds.
    JulianTime {
        epoch: hifitime::Epoch,
        unit: hifitime::Unit,
    },
    /// An integer nanosecond time variable, read as microseconds. The reference in nanoseconds.
    NanoTime { reference_nanos: i64 },
}

/// 1582-10-15, the first day of the Gregorian calendar, in Unix microseconds.
const REFORM_MICROS: i64 = -12_219_292_800_000_000;

impl Decode {
    /// Spec 8.4: the choice from the stored type and the attributes. No I/O.
    pub(crate) fn choose(stored: &DataType, attributes: &Attributes) -> Decode {
        // The read handles the fill of a string variable.
        if !(stored.is_integer() || stored.is_floating()) {
            return Decode::None;
        }
        if let Some(time) = Self::choose_time(stored, attributes) {
            return time;
        }
        if attributes.iter().any(|(key, _)| is_cf_key(key)) {
            Decode::Cf
        } else {
            Decode::None
        }
    }

    /// `Time`, `JulianTime` or `NanoTime` for a CF time variable with a supported calendar.
    fn choose_time(stored: &DataType, attributes: &Attributes) -> Option<Decode> {
        let units = attributes.get_str(UNITS)?;
        let calendar = attributes.get_str(CALENDAR);
        let calendar_key = calendar.map(str::to_ascii_lowercase);
        let packed = attributes.contains(SCALE_FACTOR) || attributes.contains(ADD_OFFSET);
        if stored.is_integer() && !packed {
            if let Some(reference_nanos) = nano_reference(units, calendar_key.as_deref()) {
                return Some(Decode::NanoTime { reference_nanos });
            }
        }
        let parsed = CfTimeUnits::parse(units).ok()?;
        match calendar_key.as_deref() {
            Some("proleptic_gregorian") => Some(Decode::Time),
            // The mixed calendar counts a reference before the reform in Julian dates.
            None | Some("standard" | "gregorian") if parsed.reference_micros < REFORM_MICROS => {
                julian_decode(units)
            }
            None | Some("standard" | "gregorian") => Some(Decode::Time),
            Some("julian") => julian_decode(units),
            Some(other) => {
                tracing::debug!(units, calendar = other, "no time decode for a CF calendar");
                None
            }
        }
    }

    /// The type that `apply` returns for `stored`.
    pub(crate) fn data_type(&self, stored: &DataType, attributes: &Attributes) -> DataType {
        match self {
            Decode::None => stored.clone(),
            Decode::Time | Decode::JulianTime { .. } | Decode::NanoTime { .. } => timestamp_type(),
            Decode::Cf => {
                let packing: Vec<DataType> = [SCALE_FACTOR, ADD_OFFSET]
                    .into_iter()
                    .filter_map(|key| attributes.get(key))
                    .map(|value| item_type(value.data_type()))
                    .collect();
                if packing.is_empty() {
                    return stored.clone();
                }
                packing
                    .into_iter()
                    .find(|t| matches!(t, DataType::Float32 | DataType::Float64))
                    .unwrap_or(DataType::Float64)
            }
        }
    }

    /// Decode one read. The input has the stored type and the variable attributes.
    pub(crate) fn apply(&self, raw: NdArrowArray) -> beacon_nd_dataset::Result<NdArrowArray> {
        match self {
            Decode::None => Ok(raw),
            Decode::Cf => Ok(decode_cf(&raw)?.0),
            Decode::Time => {
                let units_text = raw.attributes().get_str(UNITS).unwrap_or_default();
                let units = CfTimeUnits::parse(units_text)?;
                let (numbers, kept) = time_numbers(&raw, |v| fits_micros(units, v))?;
                let mut time_attributes = Attributes::new();
                for key in [UNITS, CALENDAR] {
                    if let Some(value) = raw.attributes().get(key) {
                        time_attributes.try_insert_array(key, value.clone())?;
                    }
                }
                let numbers = NdArrowArray::try_new(Arc::new(numbers), raw.dims().clone())?
                    .with_attributes(time_attributes);
                let (stamps, _) = decode_cf_time(&numbers)?;
                Ok(stamps.with_attributes(kept))
            }
            Decode::JulianTime { epoch, unit } => {
                let epoch_micros = epoch
                    .to_unix_duration()
                    .total_nanoseconds()
                    .div_euclid(1000);
                let unit_micros = (1.0 * *unit).total_nanoseconds().div_euclid(1000);
                let (numbers, kept) = time_numbers(&raw, |_| true)?;
                let stamps: TimestampMicrosecondArray = numbers
                    .iter()
                    .map(|v| v.and_then(|v| julian_micros(epoch_micros, unit_micros, v)))
                    .collect();
                Ok(NdArrowArray::try_new(Arc::new(stamps), raw.dims().clone())?
                    .with_attributes(kept))
            }
            Decode::NanoTime { reference_nanos } => {
                let (decoded, _) = decode_cf(&raw)?;
                let offsets = cast(&decoded, &DataType::Int64)?;
                let mut stamps = Vec::with_capacity(offsets.values().len());
                for offset in offsets.values().as_primitive::<Int64Type>().iter() {
                    stamps.push(nano_micros(*reference_nanos, offset));
                }
                let stamps = TimestampMicrosecondArray::from(stamps);
                let mut kept = Attributes::new();
                for (key, value) in decoded.attributes().iter() {
                    if key != UNITS && key != CALENDAR {
                        kept.try_insert_array(key, value.clone())?;
                    }
                }
                Ok(NdArrowArray::try_new(Arc::new(stamps), raw.dims().clone())?
                    .with_attributes(kept))
            }
        }
    }
}

/// `reference + offset` nanoseconds, floored to microseconds, or `None` on overflow.
fn nano_micros(reference_nanos: i64, offset: Option<i64>) -> Option<i64> {
    let nanos = reference_nanos.checked_add(offset?)?;
    Some(nanos.div_euclid(1000))
}

/// The `JulianTime` decode of `units`, or `None` when they do not parse.
fn julian_decode(units: &str) -> Option<Decode> {
    match parse_cf_time(units, Some("julian")) {
        Ok((epoch, unit)) => Some(Decode::JulianTime { epoch, unit }),
        Err(error) => {
            tracing::debug!(units, %error, "no time decode for a Julian time variable");
            None
        }
    }
}

/// The reference in nanoseconds of `<nanosecond unit> since <date>` units with a
/// Gregorian calendar and a reference after the reform, else `None`.
fn nano_reference(units: &str, calendar: Option<&str>) -> Option<i64> {
    let (unit, date) = units.split_once(" since ")?;
    if !matches!(
        unit.trim().to_ascii_lowercase().as_str(),
        "nanoseconds" | "nanosecond" | "ns"
    ) {
        return None;
    }
    // The kernel parses the date; the microsecond unit only makes the text valid.
    let reference = CfTimeUnits::parse(&format!("microseconds since {date}")).ok()?;
    match calendar {
        Some("proleptic_gregorian") => {}
        None | Some("standard" | "gregorian") if reference.reference_micros >= REFORM_MICROS => {}
        _ => return None,
    }
    reference.reference_micros.checked_mul(1000)
}

/// `epoch + round(v * unit)` in microseconds, or `None` when it is not an `i64`.
fn julian_micros(epoch_micros: i128, unit_micros: i128, v: f64) -> Option<i64> {
    let offset = (v * unit_micros as f64).round();
    // The bound keeps the cast to `i128` exact; a larger offset is outside `i64` anyway.
    if !offset.is_finite() || offset.abs() >= 1e30 {
        return None;
    }
    i64::try_from(epoch_micros + offset as i128).ok()
}

/// The value type of an attribute: the item type of a list, else its own type.
fn item_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::List(field) | DataType::LargeList(field) | DataType::FixedSizeList(field, _) => {
            field.data_type().clone()
        }
        other => other.clone(),
    }
}

/// True when `reference + round(v * step)` is an `i64` of microseconds.
fn fits_micros(units: CfTimeUnits, v: f64) -> bool {
    let offset = (v * units.step_micros as f64).round();
    // `i64::MAX as f64` is 2^63, one past the largest `i64`.
    offset.is_finite()
        && offset >= i64::MIN as f64
        && offset < i64::MAX as f64
        && units.reference_micros.checked_add(offset as i64).is_some()
}

/// The `decode_cf` values as `Float64`, null where `fits` is false, and the attributes
/// that the decode keeps, without `units` and `calendar`.
fn time_numbers(
    raw: &NdArrowArray,
    fits: impl Fn(f64) -> bool,
) -> beacon_nd_dataset::Result<(Float64Array, Attributes)> {
    let (decoded, _) = decode_cf(raw)?;
    let numbers = cast(&decoded, &DataType::Float64)?;
    let masked: Float64Array = numbers
        .values()
        .as_primitive::<Float64Type>()
        .iter()
        .map(|v| v.filter(|v| fits(*v)))
        .collect();
    let mut kept = Attributes::new();
    for (key, value) in decoded.attributes().iter() {
        if key != UNITS && key != CALENDAR {
            kept.try_insert_array(key, value.clone())?;
        }
    }
    Ok((masked, kept))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, AsArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        StringArray,
    };
    use arrow::datatypes::{
        Float32Type, Float64Type, Int16Type, Int32Type, TimestampMicrosecondType,
    };
    use chrono::NaiveDate;
    use nd_arrow_array::compute::time::timestamp_type;
    use nd_arrow_array::Dimensions;

    use super::*;

    fn array(values: ArrayRef, attributes: Attributes) -> NdArrowArray {
        let len = values.len();
        NdArrowArray::try_new(values, Dimensions::try_new([("x", len)]).unwrap())
            .unwrap()
            .with_attributes(attributes)
    }

    /// Choose the decode and apply it, as the variable does.
    fn decode(raw: &NdArrowArray) -> (Decode, NdArrowArray) {
        let decode = Decode::choose(raw.data_type(), raw.attributes());
        let out = decode.apply(raw.clone()).unwrap();
        (decode, out)
    }

    fn micros(year: i32, month: u32, day: u32, hour: u32) -> i64 {
        NaiveDate::from_ymd_opt(year, month, day)
            .unwrap()
            .and_hms_opt(hour, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_micros()
    }

    fn stamps(out: &NdArrowArray) -> Vec<Option<i64>> {
        assert_eq!(out.data_type(), &timestamp_type());
        out.values()
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect()
    }

    fn no_cf_key() -> NdArrowArray {
        array(
            Arc::new(Int32Array::from(vec![1, 2])),
            Attributes::new().with("long_name", "count"),
        )
    }

    fn fill_and_missing() -> NdArrowArray {
        array(
            Arc::new(Int16Array::from(vec![1, -9, -8, 4])),
            Attributes::new()
                .with("_FillValue", -9i16)
                .with("missing_value", vec![-8i16]),
        )
    }

    fn fill_of_another_type() -> NdArrowArray {
        array(
            Arc::new(Int16Array::from(vec![1, -9])),
            Attributes::new().with("_FillValue", -9.0f64),
        )
    }

    fn valid_range() -> NdArrowArray {
        array(
            Arc::new(Int16Array::from(vec![-1, 5, 11])),
            Attributes::new().with("valid_range", vec![0i16, 10]),
        )
    }

    fn float32_scale() -> NdArrowArray {
        array(
            Arc::new(Int16Array::from(vec![10])),
            Attributes::new().with("scale_factor", 0.5f32),
        )
    }

    fn integer_offset() -> NdArrowArray {
        array(
            Arc::new(Int16Array::from(vec![10])),
            Attributes::new().with("add_offset", 1i32),
        )
    }

    fn time() -> NdArrowArray {
        array(
            Arc::new(Float64Array::from(vec![1.0])),
            Attributes::new().with("units", "days since 1970-01-01"),
        )
    }

    fn packed_time() -> NdArrowArray {
        array(
            Arc::new(Int16Array::from(vec![10])),
            Attributes::new()
                .with("scale_factor", 0.5f32)
                .with("units", "days since 2000-01-01"),
        )
    }

    fn time_of_day() -> NdArrowArray {
        array(
            Arc::new(Float64Array::from(vec![0.0])),
            Attributes::new().with("units", "hours since 2000-01-01 12:00:00"),
        )
    }

    fn not_finite_times() -> NdArrowArray {
        array(
            Arc::new(Float64Array::from(vec![
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                1.0,
            ])),
            Attributes::new().with("units", "days since 1970-01-01"),
        )
    }

    fn julian_time() -> NdArrowArray {
        array(
            Arc::new(Float64Array::from(vec![0.0])),
            Attributes::new()
                .with("units", "days since 2000-01-01")
                .with("calendar", "julian"),
        )
    }

    fn noleap_time() -> NdArrowArray {
        array(
            Arc::new(Float64Array::from(vec![1.0])),
            Attributes::new()
                .with("units", "days since 2000-01-01")
                .with("calendar", "noleap"),
        )
    }

    fn nanosecond_time() -> NdArrowArray {
        array(
            Arc::new(Int64Array::from(vec![5i64])),
            Attributes::new().with("units", "nanoseconds since 1970-01-01"),
        )
    }

    fn huge_time() -> NdArrowArray {
        array(
            Arc::new(Float64Array::from(vec![1e300, -1e18, 1.0])),
            Attributes::new().with("units", "days since 1970-01-01"),
        )
    }

    fn string_variable() -> NdArrowArray {
        array(
            Arc::new(StringArray::from(vec!["a", "-"])),
            Attributes::new()
                .with("_FillValue", "-")
                .with("scale_factor", 0.5f32)
                .with("units", "days since 1970-01-01"),
        )
    }

    #[test]
    fn a_variable_with_no_cf_key_is_not_decoded() {
        let raw = no_cf_key();
        let (decode, out) = decode(&raw);
        assert_eq!(decode, Decode::None);
        assert_eq!(out.data_type(), &DataType::Int32);
        let values: Vec<Option<i32>> = out.values().as_primitive::<Int32Type>().iter().collect();
        assert_eq!(values, vec![Some(1), Some(2)]);
    }

    #[test]
    fn fill_and_missing_values_become_null() {
        let (decode, out) = decode(&fill_and_missing());
        assert_eq!(decode, Decode::Cf);
        let values: Vec<Option<i16>> = out.values().as_primitive::<Int16Type>().iter().collect();
        assert_eq!(values, vec![Some(1), None, None, Some(4)]);
    }

    #[test]
    fn each_missing_value_becomes_null() {
        let raw = array(
            Arc::new(Int16Array::from(vec![1, -8, 3, -7])),
            Attributes::new().with("missing_value", vec![-8i16, -7]),
        );
        let (decode, out) = decode(&raw);
        assert_eq!(decode, Decode::Cf);
        let values: Vec<Option<i16>> = out.values().as_primitive::<Int16Type>().iter().collect();
        assert_eq!(values, vec![Some(1), None, Some(3), None]);
    }

    #[test]
    fn a_valid_min_alone_nulls_the_values_below_it() {
        let raw = array(
            Arc::new(Int16Array::from(vec![-1, 0, 500])),
            Attributes::new().with("valid_min", 0i16),
        );
        let (decode, out) = decode(&raw);
        assert_eq!(decode, Decode::Cf);
        let values: Vec<Option<i16>> = out.values().as_primitive::<Int16Type>().iter().collect();
        assert_eq!(values, vec![None, Some(0), Some(500)]);
    }

    #[test]
    fn singular_abbreviated_and_capital_units_decode() {
        for (units, expected) in [
            ("hour since 2000-01-01", micros(2000, 1, 1, 2)),
            ("h since 2000-01-01", micros(2000, 1, 1, 2)),
            ("Days since 2000-01-01", micros(2000, 1, 3, 0)),
        ] {
            let raw = array(
                Arc::new(Float64Array::from(vec![2.0])),
                Attributes::new().with("units", units),
            );
            let (decode, out) = decode(&raw);
            assert_eq!(decode, Decode::Time, "{units}");
            assert_eq!(stamps(&out), vec![Some(expected)], "{units}");
        }
    }

    #[test]
    fn a_fill_of_another_type_is_applied() {
        let (_, out) = decode(&fill_of_another_type());
        let values: Vec<Option<i16>> = out.values().as_primitive::<Int16Type>().iter().collect();
        assert_eq!(values, vec![Some(1), None]);
    }

    #[test]
    fn values_outside_the_valid_range_become_null() {
        let (_, out) = decode(&valid_range());
        let values: Vec<Option<i16>> = out.values().as_primitive::<Int16Type>().iter().collect();
        assert_eq!(values, vec![None, Some(5), None]);
    }

    #[test]
    fn a_float32_scale_gives_float32() {
        let raw = float32_scale();
        let (decode, out) = decode(&raw);
        assert_eq!(
            decode.data_type(raw.data_type(), raw.attributes()),
            DataType::Float32
        );
        let values: Vec<Option<f32>> = out.values().as_primitive::<Float32Type>().iter().collect();
        assert_eq!(values, vec![Some(5.0)]);
    }

    #[test]
    fn an_integer_offset_gives_float64() {
        let (_, out) = decode(&integer_offset());
        let values: Vec<Option<f64>> = out.values().as_primitive::<Float64Type>().iter().collect();
        assert_eq!(values, vec![Some(11.0)]);
    }

    #[test]
    fn a_time_variable_gives_microseconds() {
        let (decode, out) = decode(&time());
        assert_eq!(decode, Decode::Time);
        assert_eq!(stamps(&out), vec![Some(86_400_000_000)]);
    }

    #[test]
    fn a_packed_time_variable_gives_a_timestamp() {
        let (decode, out) = decode(&packed_time());
        assert_eq!(decode, Decode::Time);
        assert_eq!(stamps(&out), vec![Some(micros(2000, 1, 6, 0))]);
    }

    #[test]
    fn a_reference_time_of_day_is_applied() {
        let (_, out) = decode(&time_of_day());
        assert_eq!(stamps(&out), vec![Some(micros(2000, 1, 1, 12))]);
    }

    #[test]
    fn nan_and_infinite_times_become_null() {
        let (_, out) = decode(&not_finite_times());
        assert_eq!(stamps(&out), vec![None, None, None, Some(86_400_000_000)]);
    }

    #[test]
    fn times_outside_the_microsecond_range_become_null() {
        let (_, out) = decode(&huge_time());
        assert_eq!(stamps(&out), vec![None, None, Some(86_400_000_000)]);
    }

    #[test]
    fn a_julian_time_decodes() {
        let (epoch, unit) =
            beacon_common::cf_time::parse_cf_time("days since 2000-01-01", Some("julian")).unwrap();
        let expected = beacon_common::cf_time::CfScale::new(epoch, unit)
            .nanos(0.0)
            .unwrap()
            / 1000;
        // Julian 2000-01-01 is Gregorian 2000-01-14.
        assert_eq!(expected, micros(2000, 1, 14, 0));

        let (decode, out) = decode(&julian_time());
        assert!(matches!(decode, Decode::JulianTime { .. }));
        assert_eq!(stamps(&out), vec![Some(expected)]);
    }

    fn julian_days(units: &str, value: f64) -> NdArrowArray {
        array(
            Arc::new(Float64Array::from(vec![value])),
            Attributes::new()
                .with("units", units)
                .with("calendar", "julian"),
        )
    }

    #[test]
    fn a_julian_time_with_an_old_epoch_decodes() {
        let (decode, out) = decode(&julian_days("days since 0001-01-01", 730_000.0));
        assert!(matches!(decode, Decode::JulianTime { .. }));
        // Julian 0001-01-01 is Gregorian 0000-12-30.
        let expected = micros(0, 12, 30, 0) + 730_000 * 86_400_000_000;
        assert_eq!(stamps(&out), vec![Some(expected)]);
    }

    #[test]
    fn a_julian_time_before_1677_decodes() {
        let (_, out) = decode(&julian_days("days since 1600-01-01", 10.5));
        // Julian 1600-01-01 is Gregorian 1600-01-11.
        assert_eq!(stamps(&out), vec![Some(micros(1600, 1, 21, 12))]);
    }

    #[test]
    fn a_noleap_time_stays_a_number() {
        let (decode, out) = decode(&noleap_time());
        assert_eq!(decode, Decode::None);
        assert_eq!(out.data_type(), &DataType::Float64);
    }

    #[test]
    fn nanosecond_units_decode_to_microseconds() {
        let (decode, out) = decode(&nanosecond_time());
        assert_eq!(decode, Decode::NanoTime { reference_nanos: 0 });
        assert_eq!(stamps(&out), vec![Some(0)]);
    }

    #[test]
    fn the_beacon_nanosecond_time_reads_back() {
        let raw = array(
            Arc::new(Int64Array::from(vec![86_400_000_001_999i64, i64::MAX, -1])),
            Attributes::new()
                .with("units", "nanoseconds since 1970-01-01T00:00:00Z")
                .with("calendar", "gregorian")
                .with("_FillValue", i64::MAX),
        );
        let (decode, out) = decode(&raw);
        assert_eq!(decode, Decode::NanoTime { reference_nanos: 0 });
        assert_eq!(stamps(&out), vec![Some(86_400_000_001), None, Some(-1)]);
    }

    #[test]
    fn a_floating_nanosecond_time_stays_a_number() {
        let raw = array(
            Arc::new(Float64Array::from(vec![5.0])),
            Attributes::new().with("units", "nanoseconds since 1970-01-01"),
        );
        let (decode, out) = decode(&raw);
        assert_eq!(decode, Decode::None);
        assert_eq!(out.data_type(), &DataType::Float64);
    }

    fn calendar_days(units: &str, calendar: Option<&str>, value: f64) -> NdArrowArray {
        let mut attributes = Attributes::new().with("units", units);
        if let Some(calendar) = calendar {
            attributes = attributes.with("calendar", calendar);
        }
        array(Arc::new(Float64Array::from(vec![value])), attributes)
    }

    #[test]
    fn a_standard_reference_before_the_reform_is_julian() {
        for calendar in [None, Some("standard"), Some("gregorian")] {
            let (decode, out) = decode(&calendar_days("days since 1500-01-01", calendar, 0.0));
            assert!(matches!(decode, Decode::JulianTime { .. }), "{calendar:?}");
            // Julian 1500-01-01 is Gregorian 1500-01-10, as cftime gives it.
            assert_eq!(
                stamps(&out),
                vec![Some(micros(1500, 1, 10, 0))],
                "{calendar:?}"
            );
        }
    }

    #[test]
    fn a_standard_reference_after_the_reform_is_gregorian() {
        let (decode, out) = decode(&calendar_days("days since 1582-10-15", None, -1.0));
        assert_eq!(decode, Decode::Time);
        // The day before the reform is Gregorian 1582-10-14, Julian 1582-10-04.
        assert_eq!(stamps(&out), vec![Some(micros(1582, 10, 14, 0))]);
    }

    #[test]
    fn a_proleptic_reference_before_the_reform_stays_gregorian() {
        let (decode, out) = decode(&calendar_days(
            "days since 1500-01-01",
            Some("proleptic_gregorian"),
            0.0,
        ));
        assert_eq!(decode, Decode::Time);
        assert_eq!(stamps(&out), vec![Some(micros(1500, 1, 1, 0))]);
    }

    #[test]
    fn an_empty_scale_factor_is_an_nd_error() {
        let raw = array(
            Arc::new(Int16Array::from(vec![10])),
            Attributes::new().with("scale_factor", Vec::<f32>::new()),
        );
        let decode = Decode::choose(raw.data_type(), raw.attributes());
        let error = decode.apply(raw).unwrap_err();
        assert!(
            matches!(error, beacon_nd_dataset::Error::Nd(_)),
            "{error:?}"
        );
    }

    #[test]
    fn a_string_variable_is_not_decoded() {
        let raw = string_variable();
        let (decode, out) = decode(&raw);
        assert_eq!(decode, Decode::None);
        assert_eq!(
            decode.data_type(raw.data_type(), raw.attributes()),
            DataType::Utf8
        );
        let values: Vec<Option<&str>> = out.values().as_string::<i32>().iter().collect();
        assert_eq!(values, vec![Some("a"), Some("-")]);
    }

    #[test]
    fn data_type_matches_apply_for_each_case() {
        for raw in [
            no_cf_key(),
            fill_and_missing(),
            fill_of_another_type(),
            valid_range(),
            float32_scale(),
            integer_offset(),
            time(),
            packed_time(),
            time_of_day(),
            not_finite_times(),
            huge_time(),
            julian_time(),
            noleap_time(),
            nanosecond_time(),
            string_variable(),
            array(
                Arc::new(Float32Array::from(vec![1.0f32])),
                Attributes::new().with("add_offset", vec![1.0f64, 2.0]),
            ),
        ] {
            let (decode, out) = decode(&raw);
            assert_eq!(
                out.data_type(),
                &decode.data_type(raw.data_type(), raw.attributes()),
                "{decode:?} on {raw:?}"
            );
        }
    }
}
