//! Row group pruning for the GeoParquet scan: the plain column filters tested
//! against the min/max statistics and the bloom filters of each row group.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::array::{ArrayRef, BooleanArray, UInt64Array};
use arrow::datatypes::{Schema, SchemaRef};
use datafusion::common::{Column, ScalarValue};
use datafusion::physical_expr::utils::{collect_columns, split_conjunction};
use datafusion::physical_expr::{PhysicalExpr, conjunction};
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_optimizer::pruning::{PruningPredicateBuilder, PruningStatistics};
use datafusion_datasource_parquet::BloomFilterStatistics;
use geoparquet::metadata::GeoParquetMetadata;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::parquet_column;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::types::SchemaDescriptor;

use crate::datafusion::reader::GeoStreamBuilder;

/// The conjuncts of `predicate` that row group statistics can test in this file,
/// rewritten onto the file's own Parquet schema.
///
/// A conjunct is left out when it reads a geometry column, whose Parquet values
/// are encoded geometry and not coordinates, or a column the file schema lacks,
/// such as a partition column. A conjunct left out only keeps more row groups.
pub(super) fn statistics_predicate(
    predicate: &Arc<dyn PhysicalExpr>,
    logical_file_schema: &SchemaRef,
    physical_file_schema: &SchemaRef,
    geo_meta: Option<&GeoParquetMetadata>,
    adapter_factory: &dyn PhysicalExprAdapterFactory,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut testable = Vec::new();
    for conjunct in split_conjunction(predicate) {
        if reads_only_plain_columns(conjunct, logical_file_schema, geo_meta) {
            testable.push(Arc::clone(conjunct));
        }
    }
    if testable.is_empty() {
        return None;
    }

    let rewriter = match adapter_factory.create(
        Arc::clone(logical_file_schema),
        Arc::clone(physical_file_schema),
    ) {
        Ok(rewriter) => rewriter,
        Err(e) => {
            tracing::debug!("GeoParquet statistics pruning skipped: {e}");
            return None;
        }
    };
    let mut rewritten = Vec::with_capacity(testable.len());
    for conjunct in testable {
        match rewriter.rewrite(conjunct) {
            Ok(expr) => rewritten.push(expr),
            Err(e) => tracing::debug!("GeoParquet statistics pruning skips a filter: {e}"),
        }
    }
    if rewritten.is_empty() {
        None
    } else {
        Some(conjunction(rewritten))
    }
}

/// True when every column `expr` reads is a non-geometry column of the file schema.
fn reads_only_plain_columns(
    expr: &Arc<dyn PhysicalExpr>,
    logical_file_schema: &Schema,
    geo_meta: Option<&GeoParquetMetadata>,
) -> bool {
    let columns = collect_columns(expr);
    if columns.is_empty() {
        return false;
    }
    for column in &columns {
        // The predicate indexes the table schema, whose file columns come first.
        let Some(field) = logical_file_schema.fields().get(column.index()) else {
            return false;
        };
        if field.name() != column.name() {
            return false;
        }
        if let Some(geo_meta) = geo_meta
            && geo_meta.columns.contains_key(column.name())
        {
            return false;
        }
    }
    true
}

/// The row groups of `keep` whose statistics may match `predicate`.
///
/// A row group without statistics for a column is kept. So is every row group
/// when the predicate cannot be built or evaluated.
pub(super) fn prune_by_statistics(
    predicate: Arc<dyn PhysicalExpr>,
    arrow_schema: &SchemaRef,
    parquet_schema: &SchemaDescriptor,
    row_groups: &[RowGroupMetaData],
    keep: Vec<usize>,
) -> Vec<usize> {
    let Some(pruning) = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(arrow_schema))
        .build(predicate)
    else {
        return keep;
    };

    let mut kept_groups = Vec::with_capacity(keep.len());
    for &index in &keep {
        kept_groups.push(&row_groups[index]);
    }
    let statistics = RowGroupStatistics {
        arrow_schema,
        parquet_schema,
        row_groups: kept_groups,
    };

    match pruning.prune(&statistics) {
        Ok(may_match) => {
            let mut matched = Vec::with_capacity(keep.len());
            for (index, verdict) in keep.into_iter().zip(may_match) {
                if verdict {
                    matched.push(index);
                }
            }
            matched
        }
        Err(e) => {
            tracing::debug!("GeoParquet statistics pruning skipped: {e}");
            keep
        }
    }
}

/// Keep the row groups whose bloom filters can hold the values of the equality
/// and `IN` filters. A row group with no bloom filter, or one that fails to read, is kept.
pub(super) async fn prune_by_bloom_filters(
    predicate: Arc<dyn PhysicalExpr>,
    builder: &mut GeoStreamBuilder,
    keep: Vec<usize>,
) -> Vec<usize> {
    let Some(pruning) = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(builder.schema()))
        .build(predicate)
    else {
        return keep;
    };
    let mut columns = Vec::new();
    for name in pruning.literal_columns() {
        if let Some((index, _)) = parquet_column(builder.parquet_schema(), pruning.schema(), &name)
        {
            let descriptor = builder.parquet_schema().column(index);
            columns.push((
                name,
                index,
                descriptor.physical_type(),
                descriptor.type_length(),
            ));
        }
    }
    if columns.is_empty() {
        return keep;
    }

    let mut matched = Vec::with_capacity(keep.len());
    for row_group in keep {
        let mut filters = BloomFilterStatistics::with_capacity(columns.len());
        for (name, index, physical_type, type_length) in &columns {
            match builder
                .get_row_group_column_bloom_filter(row_group, *index)
                .await
            {
                Ok(Some(filter)) => {
                    filters.insert(name.clone(), filter, *physical_type, *type_length)
                }
                Ok(None) => {}
                Err(e) => tracing::debug!("GeoParquet bloom filter skipped: {e}"),
            }
        }
        let may_match = match pruning.prune(&filters) {
            Ok(verdicts) => verdicts.first().copied().unwrap_or(true),
            Err(e) => {
                tracing::debug!("GeoParquet bloom filter pruning skipped: {e}");
                true
            }
        };
        if may_match {
            matched.push(row_group);
        }
    }
    matched
}

/// The min/max statistics of some row groups of one file, for a pruning predicate.
struct RowGroupStatistics<'a> {
    arrow_schema: &'a Schema,
    parquet_schema: &'a SchemaDescriptor,
    row_groups: Vec<&'a RowGroupMetaData>,
}

impl<'a> RowGroupStatistics<'a> {
    fn converter(&self, column: &Column) -> Option<StatisticsConverter<'a>> {
        let converter =
            StatisticsConverter::try_new(&column.name, self.arrow_schema, self.parquet_schema)
                .ok()?;
        Some(converter.with_missing_null_counts_as_zero(true))
    }
}

impl PruningStatistics for RowGroupStatistics<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?
            .row_group_mins(self.row_groups.iter().copied())
            .ok()
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.converter(column)?
            .row_group_maxes(self.row_groups.iter().copied())
            .ok()
    }

    fn num_containers(&self) -> usize {
        self.row_groups.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let counts = self
            .converter(column)?
            .row_group_null_counts(self.row_groups.iter().copied())
            .ok()?;
        Some(Arc::new(counts))
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let mut counts = Vec::with_capacity(self.row_groups.len());
        for row_group in &self.row_groups {
            counts.push(row_group.num_rows() as u64);
        }
        Some(Arc::new(UInt64Array::from(counts)))
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}
