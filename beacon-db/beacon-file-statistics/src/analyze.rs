//! The analysis of one file: its statistics, cast to the column types of a layout.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Context;
use arrow::datatypes::DataType;
use beacon_datafusion_ext::format_ext::try_file_format_factory_ext;
use beacon_datafusion_ext::listing_factory::try_listing_factory_from_session;
use beacon_external_table::statistics_cache::StatisticsRegistration;
use beacon_type_widening::ArrowTypeWideningStrategy;
use datafusion::common::ColumnStatistics;
use datafusion::datasource::file_format::FileFormat;
use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use object_store::{ObjectMeta, ObjectStore};

use crate::format::{FileFormatStatistics, FileStatisticsOutput};
use crate::layout::{Layout, StatisticsColumn};

/// The range of one statistics column in one file.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct ColumnValues {
    /// The minimum, in the statistics type of the column.
    pub min: Option<ScalarValue>,
    /// The maximum, in the statistics type of the column.
    pub max: Option<ScalarValue>,
    /// The number of nulls, if the format reports it.
    pub null_count: Option<u64>,
}

/// The analysis of one file version.
#[derive(Debug, Clone)]
pub(crate) struct AnalyzedFile {
    pub object: ObjectMeta,
    pub stamp: u64,
    /// Whether the format could not read the statistics of the file.
    pub failed: bool,
    pub row_count: Option<u64>,
    /// One entry for each column of the layout, in layout order.
    pub columns: Vec<ColumnValues>,
}

/// The format a refresh analyzes the files of a table with.
///
/// Only `create_for_analysis` gives real statistics. Some formats built in
/// another way give unknown statistics, so that a query never pays for them.
///
/// # Errors
///
/// Returns an error when the table has no location or the format is unknown.
pub(crate) fn analysis_format(
    state: &SessionState,
    registration: &StatisticsRegistration,
) -> anyhow::Result<Arc<dyn FileFormat>> {
    let url = registration
        .urls
        .first()
        .context("the table has no location")?;
    let file_type = registration.file_type.as_str();
    if let Some(factory) = try_file_format_factory_ext(state, file_type) {
        let listing = try_listing_factory_from_session(state)
            .context("the session has no listing factory")?;
        return Ok(factory.create_for_analysis(
            state,
            &registration.format_options,
            url,
            &listing,
        )?);
    }
    let factory = state
        .get_file_format_factory(file_type)
        .with_context(|| format!("no format is registered for '{file_type}'"))?;
    Ok(factory.create(state, &registration.format_options)?)
}

/// Reads the statistics of `object` and casts them to the types of `layout`.
///
/// A file the format cannot read gives a failed analysis with no ranges, so it
/// is not analyzed again until it changes.
pub(crate) async fn analyze(
    format: &Arc<dyn FileFormat>,
    session: Arc<SessionContext>,
    store: Arc<dyn ObjectStore>,
    object: ObjectMeta,
    stamp: u64,
    layout: &Layout,
    type_widening: &dyn ArrowTypeWideningStrategy,
) -> AnalyzedFile {
    let started = Instant::now();
    let output = format
        .fetch_statistics(session, store, object.clone(), layout.analysis_columns())
        .await;
    tracing::debug!(
        path = %object.location,
        ok = output.is_ok(),
        elapsed_ms = started.elapsed().as_millis() as u64,
        "analyzed a file"
    );
    match output {
        Ok(output) => {
            let (row_count, columns) = column_values(&output, layout, type_widening);
            AnalyzedFile {
                object,
                stamp,
                failed: false,
                row_count,
                columns,
            }
        }
        Err(error) => {
            tracing::debug!(
                path = %object.location,
                error = format!("{error:#}"),
                "the analysis of a file failed; it is stored with no statistics"
            );
            AnalyzedFile {
                object,
                stamp,
                failed: true,
                row_count: None,
                columns: vec![ColumnValues::default(); layout.columns.len()],
            }
        }
    }
}

/// The row count and the range of each layout column in `output`.
///
/// The statistics match the fields of the file schema by position, and the
/// layout columns by name. A column the file does not have gives no range.
pub(crate) fn column_values(
    output: &FileStatisticsOutput,
    layout: &Layout,
    type_widening: &dyn ArrowTypeWideningStrategy,
) -> (Option<u64>, Vec<ColumnValues>) {
    let statistics = &output.statistics;
    let row_count = statistics.num_rows.get_value().map(|rows| *rows as u64);
    let by_name: HashMap<&str, usize> = output
        .schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| (field.name().as_str(), index))
        .collect();
    let mut columns = Vec::with_capacity(layout.columns.len());
    for column in &layout.columns {
        let Some(index) = by_name.get(column.name.as_str()) else {
            columns.push(ColumnValues::default());
            continue;
        };
        let (Some(field), Some(file_column)) = (
            output.schema.fields().get(*index),
            statistics.column_statistics.get(*index),
        ) else {
            columns.push(ColumnValues::default());
            continue;
        };
        columns.push(file_column_values(
            field.data_type(),
            file_column,
            column,
            type_widening,
        ));
    }
    (row_count, columns)
}

/// The values of one file column of type `source` for the layout `column`.
///
/// A lenient cast of the table strategy gives no values at all: the scan may
/// read a value of this file as null, so neither the range nor the null count holds.
fn file_column_values(
    source: &DataType,
    file_column: &ColumnStatistics,
    column: &StatisticsColumn,
    type_widening: &dyn ArrowTypeWideningStrategy,
) -> ColumnValues {
    if type_widening.casts_leniently(source, &column.table_type) {
        return ColumnValues::default();
    }
    ColumnValues {
        min: cast_value(file_column.min_value.get_value(), source, &column.data_type),
        max: cast_value(file_column.max_value.get_value(), source, &column.data_type),
        null_count: null_count(file_column),
    }
}

/// `value` of a file column of type `source`, in the statistics type `stored`.
///
/// `None` for a failed cast, a null value, or a cast that does not keep the
/// order of the values. "9" sorts after "100" as text, so a number range cast to
/// text, or a text range cast to a number, bounds nothing.
///
/// `get_value` gives `Exact` and `Inexact` bounds, as DataFusion's own pruning
/// takes them. That is correct while an inexact bound is wider than the true bound.
fn cast_value(
    value: Option<&ScalarValue>,
    source: &DataType,
    stored: &DataType,
) -> Option<ScalarValue> {
    let value = value?;
    let source_order = order_family(source)?;
    if order_family(stored) != Some(source_order) {
        return None;
    }
    let value = value.cast_to(stored).ok()?;
    if value.is_null() { None } else { Some(value) }
}

/// The values a cast keeps the order of. A cast inside one family keeps the
/// order of its values; a cast across two families does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OrderFamily {
    Boolean,
    Number,
    Datetime,
    Time,
    Duration,
    Text,
    Binary,
}

/// The order family of `data_type`, or `None` for a type with no range.
fn order_family(data_type: &DataType) -> Option<OrderFamily> {
    use DataType::*;
    match data_type {
        Boolean => Some(OrderFamily::Boolean),
        Int8
        | Int16
        | Int32
        | Int64
        | UInt8
        | UInt16
        | UInt32
        | UInt64
        | Float16
        | Float32
        | Float64
        | Decimal32(_, _)
        | Decimal64(_, _)
        | Decimal128(_, _)
        | Decimal256(_, _) => Some(OrderFamily::Number),
        Date32 | Date64 | Timestamp(_, _) => Some(OrderFamily::Datetime),
        Time32(_) | Time64(_) => Some(OrderFamily::Time),
        Duration(_) => Some(OrderFamily::Duration),
        Utf8 | LargeUtf8 | Utf8View => Some(OrderFamily::Text),
        Binary | LargeBinary | BinaryView => Some(OrderFamily::Binary),
        _ => None,
    }
}

/// The null count of a column. An absent count stays absent.
///
/// DataFusion prunes `IS NOT NULL` on `null_count != row_count`, so two unknown
/// counts stored as zero read as "each value is null" and drop a file full of values.
fn null_count(column: &ColumnStatistics) -> Option<u64> {
    column.null_count.get_value().map(|count| *count as u64)
}

#[cfg(test)]
mod tests {
    use arrow::datatypes::{Field, Schema, TimeUnit};
    use beacon_type_widening::{DefaultArrowTypeWidening, NumpyArrowTypeWidening};
    use datafusion::common::Statistics;
    use datafusion::common::stats::Precision;

    use super::*;

    fn layout() -> Layout {
        let table = Schema::new(vec![
            Field::new("TEMP", DataType::Float64, true),
            Field::new("DEPTH", DataType::Int64, true),
        ]);
        Layout::new(&table, None).expect("a layout")
    }

    fn known(min: ScalarValue, max: ScalarValue, nulls: usize) -> ColumnStatistics {
        ColumnStatistics {
            null_count: Precision::Exact(nulls),
            min_value: Precision::Exact(min),
            max_value: Precision::Exact(max),
            ..Default::default()
        }
    }

    fn output(
        fields: Vec<Field>,
        columns: Vec<ColumnStatistics>,
        rows: Precision<usize>,
    ) -> FileStatisticsOutput {
        FileStatisticsOutput {
            schema: Arc::new(Schema::new(fields)),
            statistics: Statistics {
                num_rows: rows,
                total_byte_size: Precision::Absent,
                column_statistics: columns,
            },
        }
    }

    #[test]
    fn columns_match_by_name_and_cast_to_the_table_type() {
        // The file has DEPTH first, as Int32, and no TEMP.
        let file = output(
            vec![Field::new("DEPTH", DataType::Int32, true)],
            vec![known(
                ScalarValue::Int32(Some(3)),
                ScalarValue::Int32(Some(9)),
                1,
            )],
            Precision::Exact(10),
        );

        let (rows, columns) = column_values(&file, &layout(), &DefaultArrowTypeWidening::new());

        assert_eq!(rows, Some(10));
        assert_eq!(columns[0], ColumnValues::default(), "the file has no TEMP");
        assert_eq!(columns[1].min, Some(ScalarValue::Int64(Some(3))));
        assert_eq!(columns[1].max, Some(ScalarValue::Int64(Some(9))));
        assert_eq!(columns[1].null_count, Some(1));
    }

    #[test]
    fn a_lenient_cast_or_a_text_range_gives_no_range() {
        let file = output(
            vec![
                Field::new("TEMP", DataType::Utf8, true),
                Field::new("DEPTH", DataType::Utf8, true),
            ],
            vec![
                known(
                    ScalarValue::Utf8(Some("a".into())),
                    ScalarValue::Utf8(Some("b".into())),
                    0,
                ),
                known(
                    ScalarValue::Utf8(Some("7".into())),
                    ScalarValue::Utf8(Some("8".into())),
                    0,
                ),
            ],
            Precision::Absent,
        );

        let strict = column_values(&file, &layout(), &DefaultArrowTypeWidening::new()).1;
        let lenient = column_values(
            &file,
            &layout(),
            &DefaultArrowTypeWidening::keeping_first_type(),
        )
        .1;

        assert_eq!(strict[0].min, None, "'a' does not cast to a float");
        assert_eq!(
            strict[1].min, None,
            "a text range does not bound the numbers: '10' sorts before '7'"
        );
        assert_eq!(
            strict[1].null_count,
            Some(0),
            "a strict cast keeps the null count"
        );
        assert_eq!(
            lenient[1],
            ColumnValues::default(),
            "the scan may read a lenient cast as null, so no count holds"
        );
    }

    /// The numpy method types a number beside text as text. "9" sorts after
    /// "100", so the range of the numbers cast to text bounds nothing.
    #[test]
    fn a_number_range_cast_to_text_gives_no_range() {
        let table = Schema::new(vec![Field::new("v", DataType::Utf8, true)]);
        let layout = Layout::new(&table, None).expect("a layout");
        let file = output(
            vec![Field::new("v", DataType::Int64, true)],
            vec![known(
                ScalarValue::Int64(Some(9)),
                ScalarValue::Int64(Some(100)),
                0,
            )],
            Precision::Exact(2),
        );

        let (_, columns) = column_values(&file, &layout, &NumpyArrowTypeWidening::new());

        assert_eq!(columns[0].min, None);
        assert_eq!(columns[0].max, None);
        assert_eq!(columns[0].null_count, Some(0));
    }

    #[test]
    fn absent_values_and_counts_stay_absent() {
        let file = output(
            vec![Field::new("TEMP", DataType::Float64, true)],
            vec![ColumnStatistics {
                max_value: Precision::Inexact(ScalarValue::Float64(Some(9.0))),
                ..Default::default()
            }],
            Precision::Absent,
        );

        let (rows, columns) = column_values(&file, &layout(), &DefaultArrowTypeWidening::new());

        assert_eq!(rows, None);
        assert_eq!(columns[0].min, None);
        assert_eq!(columns[0].max, Some(ScalarValue::Float64(Some(9.0))));
        assert_eq!(columns[0].null_count, None);
    }

    #[test]
    fn a_microsecond_time_casts_to_a_nanosecond_table_type() {
        let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
        let nanos = DataType::Timestamp(TimeUnit::Nanosecond, None);
        let table = Schema::new(vec![Field::new("time", nanos, true)]);
        let layout = Layout::new(&table, None).expect("a layout");
        let file = output(
            vec![Field::new("time", micros, true)],
            vec![known(
                ScalarValue::TimestampMicrosecond(Some(1), None),
                ScalarValue::TimestampMicrosecond(Some(1), None),
                0,
            )],
            Precision::Exact(1),
        );

        let (_, columns) = column_values(&file, &layout, &DefaultArrowTypeWidening::new());

        let expected = Some(ScalarValue::TimestampNanosecond(Some(1000), None));
        assert_eq!(columns[0].min, expected);
        assert_eq!(columns[0].max, expected);
    }
}
