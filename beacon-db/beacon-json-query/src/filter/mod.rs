use and::And;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::Column;
use datafusion::execution::SessionState;
use datafusion::logical_expr::*;
use datafusion::{arrow::datatypes::DataType, prelude::Expr};
use gt::Gt;
use gte::Gteq;
use is_not_null::IsNotNull;
use is_null::IsNull;
use lt::Lt;
use lte::Lteq;
use or::Or;

pub mod and;
pub mod between;
pub mod eq;
pub mod geo_json;
pub mod gt;
pub mod gte;
pub mod is_not_null;
pub mod is_null;
pub mod lt;
pub mod lte;
pub mod neq;
pub mod or;

/// A row filter expression for a structured query.
///
/// Boolean combinators (`and`, `or`) nest other filters; the remaining variants
/// are leaf predicates over a single column. Comparison predicates (`eq`, `neq`,
/// `gt`, `gt_eq`, `lt`, `lt_eq`, `between`) and the GeoJSON predicate are matched
/// by their fields rather than a wrapping tag.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Filter {
    /// All of the contained filters must match.
    #[serde(alias = "and")]
    And(And),
    /// Any of the contained filters must match.
    #[serde(alias = "or")]
    Or(Or),
    #[serde(
        alias = "is_not_null",
        alias = "skip_fill_values",
        alias = "skip_missing"
    )]
    IsNotNull(IsNotNull),
    #[serde(alias = "is_null")]
    IsNull(IsNull),
    #[serde(untagged)]
    Between(between::Between),
    #[serde(untagged)]
    Eq(eq::Eq),
    #[serde(untagged)]
    Neq(neq::Neq),
    #[serde(untagged)]
    Gt(Gt),
    #[serde(untagged)]
    Gteq(Gteq),
    #[serde(untagged)]
    Lt(Lt),
    #[serde(untagged)]
    Lteq(Lteq),
    #[serde(untagged)]
    GeoJson(geo_json::GeoJsonFilter),
}

impl Filter {
    pub fn parse(
        &self,
        session_state: &SessionState,
        schema: &Schema,
    ) -> datafusion::error::Result<Expr> {
        match self {
            Filter::And(and) => and.parse(session_state, schema),
            Filter::Or(or) => or.parse(session_state, schema),
            Filter::Between(between) => between.parse(session_state, schema),
            Filter::Gt(gt) => gt.parse(session_state, schema),
            Filter::Gteq(gteq) => gteq.parse(session_state, schema),
            Filter::IsNotNull(is_not_null) => is_not_null.parse(session_state, schema),
            Filter::IsNull(is_null) => is_null.parse(session_state, schema),
            Filter::Lt(lt) => lt.parse(session_state, schema),
            Filter::Lteq(lteq) => lteq.parse(session_state, schema),
            Filter::Eq(eq) => eq.parse(session_state, schema),
            Filter::Neq(neq) => neq.parse(session_state, schema),
            Filter::GeoJson(geo_json_filter) => geo_json_filter.parse(session_state, schema),
        }
    }

    /// The number of leaf predicates and `and`/`or` lists in the filter.
    pub fn term_count(&self) -> usize {
        match self {
            Filter::And(And(filters)) | Filter::Or(Or(filters)) => {
                let mut count = 1;
                for filter in filters {
                    count += filter.term_count();
                }
                count
            }
            _ => 1,
        }
    }

    /// Appends every column the filter reads, in the order the filter names them.
    pub fn collect_columns(&self, columns: &mut Vec<String>) {
        match self {
            Filter::And(And(filters)) | Filter::Or(Or(filters)) => {
                for filter in filters {
                    filter.collect_columns(columns);
                }
            }
            Filter::IsNotNull(is_not_null) => columns.push(is_not_null.column.clone()),
            Filter::IsNull(is_null) => columns.push(is_null.column.clone()),
            Filter::Between(between) => columns.push(between.column().to_string()),
            Filter::Eq(eq) => columns.push(eq.column().to_string()),
            Filter::Neq(neq) => columns.push(neq.column().to_string()),
            Filter::Gt(gt) => columns.push(gt.column().to_string()),
            Filter::Gteq(gteq) => columns.push(gteq.column().to_string()),
            Filter::Lt(lt) => columns.push(lt.column().to_string()),
            Filter::Lteq(lteq) => columns.push(lteq.column().to_string()),
            Filter::GeoJson(geo_json_filter) => {
                let (longitude, latitude) = geo_json_filter.columns();
                columns.push(longitude.to_string());
                columns.push(latitude.to_string());
            }
        }
    }
}

/// Gives each single-column comparison a `column()` accessor. Every variant names its column.
macro_rules! impl_leaf_column {
    ($($leaf:ty),* $(,)?) => {
        $(
            impl $leaf {
                /// The column this comparison reads.
                pub fn column(&self) -> &str {
                    match self {
                        Self::Number { column, .. }
                        | Self::Timestamp { column, .. }
                        | Self::String { column, .. } => column,
                    }
                }
            }
        )*
    };
}

impl_leaf_column!(between::Between, eq::Eq, neq::Neq, Gt, Gteq, Lt, Lteq);

/// The most terms (leaf predicates plus `and`/`or` lists) that the filters of one query can hold.
///
/// DataFusion rewrites a conjunction into a left-deep chain, so a long term list overflows the
/// stack in the optimizer. This limit matches the expression depth limit of the SQL path.
pub const MAX_FILTER_TERMS: usize = 1_000;

/// A JSON number in a filter. An integer stays exact; it does not go through `f64`.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(untagged)]
pub enum FilterNumber {
    /// A JSON number without a fraction that fits `i64`.
    Integer(i64),
    /// A JSON number without a fraction above `i64::MAX`.
    Unsigned(u64),
    /// Any other JSON number.
    Float(f64),
}

impl FilterNumber {
    /// The number as `f64`. A large integer can lose precision here.
    pub fn as_f64(&self) -> f64 {
        match self {
            FilterNumber::Integer(value) => *value as f64,
            FilterNumber::Unsigned(value) => *value as f64,
            FilterNumber::Float(value) => *value,
        }
    }

    /// The literal for a column of an unknown type.
    pub fn to_expr(&self) -> Expr {
        match self {
            FilterNumber::Integer(value) => lit(*value),
            FilterNumber::Unsigned(value) => lit(*value),
            FilterNumber::Float(value) => lit(*value),
        }
    }
}

/// The literal of `number` in the type of the column, when the value fits that type exactly.
///
/// A literal of the column type keeps pushdown and statistics pruning. A value that does not fit
/// exactly, such as `1.5` on an integer column, keeps its own type, so the comparison stays exact.
pub(crate) fn try_coerce_number_to_schema(number: &FilterNumber, dtype: &DataType) -> Expr {
    let coerced = match number {
        FilterNumber::Integer(value) => coerce_integer(*value, dtype),
        FilterNumber::Unsigned(value) => coerce_unsigned(*value, dtype),
        FilterNumber::Float(value) => coerce_float(*value, dtype),
    };
    match coerced {
        Some(expr) => expr,
        None => number.to_expr(),
    }
}

fn coerce_integer(value: i64, dtype: &DataType) -> Option<Expr> {
    match dtype {
        DataType::Int8 => cast::i8(value).ok().map(lit),
        DataType::Int16 => cast::i16(value).ok().map(lit),
        DataType::Int32 => cast::i32(value).ok().map(lit),
        DataType::Int64 => Some(lit(value)),
        DataType::UInt8 => cast::u8(value).ok().map(lit),
        DataType::UInt16 => cast::u16(value).ok().map(lit),
        DataType::UInt32 => cast::u32(value).ok().map(lit),
        DataType::UInt64 => cast::u64(value).ok().map(lit),
        DataType::Float32 => Some(lit(value as f32)),
        _ => Some(lit(value as f64)),
    }
}

fn coerce_unsigned(value: u64, dtype: &DataType) -> Option<Expr> {
    match dtype {
        DataType::UInt64 => Some(lit(value)),
        DataType::Float32 => Some(lit(value as f32)),
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => None,
        _ => Some(lit(value as f64)),
    }
}

fn coerce_float(value: f64, dtype: &DataType) -> Option<Expr> {
    let integral = value.fract() == 0.0;
    match dtype {
        DataType::Int8 if integral => cast::i8(value).ok().map(lit),
        DataType::Int16 if integral => cast::i16(value).ok().map(lit),
        DataType::Int32 if integral => cast::i32(value).ok().map(lit),
        DataType::Int64 if integral => cast::i64(value).ok().map(lit),
        DataType::UInt8 if integral => cast::u8(value).ok().map(lit),
        DataType::UInt16 if integral => cast::u16(value).ok().map(lit),
        DataType::UInt32 if integral => cast::u32(value).ok().map(lit),
        DataType::UInt64 if integral => cast::u64(value).ok().map(lit),
        DataType::Float32 => cast::f32(value).ok().map(lit),
        _ => None,
    }
}

/// The nanosecond timestamp literal of `value`.
///
/// A nanosecond timestamp holds the years 1677 to 2262 only, so a value outside is an error.
pub(crate) fn timestamp_literal(value: &chrono::NaiveDateTime) -> datafusion::error::Result<Expr> {
    match value.and_utc().timestamp_nanos_opt() {
        Some(nanos) => Ok(datafusion::prelude::lit_timestamp_nano(nanos)),
        None => Err(datafusion::error::DataFusionError::Plan(format!(
            "the timestamp {value} is outside the range of a nanosecond timestamp \
             (1677-09-21 to 2262-04-11)"
        ))),
    }
}

/// Joins `exprs` with `operator` as a balanced tree, so the depth grows with log2 of the count.
///
/// An empty list gives `identity`.
pub(crate) fn balanced_tree(exprs: Vec<Expr>, operator: Operator, identity: Expr) -> Expr {
    let mut level = exprs;
    if level.is_empty() {
        return identity;
    }
    while level.len() > 1 {
        let mut next = Vec::with_capacity(level.len().div_ceil(2));
        let mut items = level.into_iter();
        while let Some(left) = items.next() {
            match items.next() {
                Some(right) => next.push(binary_expr(left, operator, right)),
                None => next.push(left),
            }
        }
        level = next;
    }
    level.remove(0)
}

/// Refuses `filters` when they hold more than [`MAX_FILTER_TERMS`] terms.
pub fn check_filter_terms(filters: &[Filter]) -> anyhow::Result<()> {
    let mut terms = 0;
    for filter in filters {
        terms += filter.term_count();
    }
    if terms > MAX_FILTER_TERMS {
        anyhow::bail!(
            "the query filter holds {terms} terms, more than the limit of {MAX_FILTER_TERMS}; \
             write a long list of comparisons as a range or split the query"
        );
    }
    Ok(())
}

pub(crate) fn get_column_type(
    schema: &datafusion::arrow::datatypes::Schema,
    column_name: &str,
) -> Option<DataType> {
    schema
        .field_with_name(column_name)
        .ok()
        .map(|field| field.data_type().clone())
}

pub(crate) fn parse_column_name(name: &str) -> Expr {
    col(Column::from_name(name))
}

#[cfg(test)]
mod tests {
    use super::*;

    use datafusion::arrow::datatypes::Field;
    use datafusion::prelude::SessionContext;
    use datafusion::scalar::ScalarValue;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("depth", DataType::Int32, true),
            Field::new("temperature", DataType::Float64, true),
            Field::new("platform", DataType::Utf8, true),
        ])
    }

    /// Round-trip a JSON filter through `Filter`'s (mostly untagged) deserializer
    /// and render it against the schema. Untagged matching is order-sensitive, so
    /// this is the only way to pin which variant a payload lands on.
    fn parse_json(json: &str) -> Expr {
        let filter: Filter = serde_json::from_str(json).expect("filter should deserialize");
        let session_ctx = SessionContext::new();
        filter
            .parse(&session_ctx.state(), &schema())
            .expect("filter should parse")
    }

    /// A JSON number is coerced to the column's Arrow type, so the predicate does
    /// not force the whole (integer) column to be cast to Float64 at scan time —
    /// which would defeat pushdown and statistics pruning.
    #[test]
    fn number_literals_are_coerced_to_the_column_type() {
        let expr = try_coerce_number_to_schema(&FilterNumber::Float(3.0), &DataType::Int32);
        assert_eq!(expr, lit(3i32));
        let expr = try_coerce_number_to_schema(&FilterNumber::Integer(3), &DataType::UInt8);
        assert_eq!(expr, lit(3u8));
        // A type with no narrowing rule keeps the Float64 literal.
        let expr = try_coerce_number_to_schema(&FilterNumber::Float(3.0), &DataType::Utf8);
        assert_eq!(expr, lit(3.0f64));
        let expr = try_coerce_number_to_schema(&FilterNumber::Integer(3), &DataType::Utf8);
        assert_eq!(expr, lit(3.0f64));
    }

    /// A value that does not fit the column type keeps its own type. It does not wrap.
    #[test]
    fn out_of_range_number_literals_keep_their_own_type() {
        assert_eq!(
            try_coerce_number_to_schema(&FilterNumber::Float(1e18), &DataType::Int8),
            lit(1e18)
        );
        assert_eq!(
            try_coerce_number_to_schema(&FilterNumber::Float(-1.0), &DataType::UInt32),
            lit(-1.0f64)
        );
        assert_eq!(
            try_coerce_number_to_schema(&FilterNumber::Integer(-1), &DataType::UInt32),
            lit(-1i64)
        );
    }

    /// A fractional bound on an integer column keeps its Float64 type, so `depth < 1.5`
    /// does not become `depth < 1`.
    #[test]
    fn fractional_literals_stay_float_on_integer_columns() {
        assert_eq!(
            try_coerce_number_to_schema(&FilterNumber::Float(1.5), &DataType::Int32),
            lit(1.5f64)
        );
        assert_eq!(
            try_coerce_number_to_schema(&FilterNumber::Float(-1.5), &DataType::Int64),
            lit(-1.5f64)
        );
        assert_eq!(
            parse_json(r#"{"column": "depth", "lt": 1.5}"#),
            parse_column_name("depth").lt(lit(1.5f64))
        );
    }

    /// An integer above 2^53 stays exact on an Int64 or UInt64 column.
    #[test]
    fn large_integers_keep_their_precision() {
        let big = 9_007_199_254_740_993i64;
        let filter: Filter =
            serde_json::from_str(&format!(r#"{{"column": "id", "eq": {big}}}"#)).unwrap();
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let expr = filter
            .parse(&SessionContext::new().state(), &schema)
            .unwrap();
        assert_eq!(expr, parse_column_name("id").eq(lit(big)));

        let huge = u64::MAX - 1;
        let filter: Filter =
            serde_json::from_str(&format!(r#"{{"column": "id", "eq": {huge}}}"#)).unwrap();
        let schema = Schema::new(vec![Field::new("id", DataType::UInt64, true)]);
        let expr = filter
            .parse(&SessionContext::new().state(), &schema)
            .unwrap();
        assert_eq!(expr, parse_column_name("id").eq(lit(huge)));
    }

    /// A leaf with an extra key is an error. It does not drop the key.
    #[test]
    fn a_leaf_with_an_unknown_key_is_rejected() {
        for json in [
            r#"{"column": "depth", "gt": 0, "lt": 10}"#,
            r#"{"column": "depth", "eq": 3, "typo": 1}"#,
            r#"{"column": "depth", "gt_eq": 0, "lt_eq": 10, "lt": 5}"#,
            r#"{"longitude_column": "lon", "latitude_column": "lat",
                "geometry": {"type": "Point", "coordinates": [0.0, 0.0]}, "srid": 4326}"#,
        ] {
            assert!(serde_json::from_str::<Filter>(json).is_err(), "{json}");
        }
    }

    /// A timestamp outside 1677-2262 is an error, not a panic.
    #[test]
    fn a_timestamp_outside_the_nanosecond_range_is_an_error() {
        let session_ctx = SessionContext::new();
        for json in [
            r#"{"column": "depth", "eq": "1500-01-01T00:00:00"}"#,
            r#"{"column": "depth", "neq": "1500-01-01T00:00:00"}"#,
            r#"{"column": "depth", "gt": "2300-01-01T00:00:00"}"#,
            r#"{"column": "depth", "gt_eq": "2300-01-01T00:00:00"}"#,
            r#"{"column": "depth", "lt": "1500-01-01T00:00:00"}"#,
            r#"{"column": "depth", "lt_eq": "1500-01-01T00:00:00"}"#,
            r#"{"column": "depth", "gt_eq": "2000-01-01T00:00:00", "lt_eq": "2300-01-01T00:00:00"}"#,
        ] {
            let filter: Filter = serde_json::from_str(json).expect(json);
            assert!(
                filter.parse(&session_ctx.state(), &schema()).is_err(),
                "{json}"
            );
        }
    }

    /// A long `and` list becomes a balanced tree, so the depth stays small.
    #[test]
    fn long_combinator_lists_build_a_balanced_tree() {
        let mut items = vec![];
        for _ in 0..512 {
            items.push(r#"{"column": "depth", "gt": 0}"#);
        }
        let expr = parse_json(&format!(r#"{{"and": [{}]}}"#, items.join(",")));
        assert_eq!(expr_depth(&expr), 10);
    }

    fn expr_depth(expr: &Expr) -> usize {
        match expr {
            Expr::BinaryExpr(binary) if binary.op == Operator::And || binary.op == Operator::Or => {
                1 + expr_depth(&binary.left).max(expr_depth(&binary.right))
            }
            _ => 1,
        }
    }

    /// Every leaf and every `and`/`or` list counts against the term limit.
    #[test]
    fn term_count_counts_leaves_and_lists() {
        let filter: Filter = serde_json::from_str(
            r#"{"and": [{"column": "depth", "gt": 0}, {"or": [{"is_null": {"column": "q"}}]}]}"#,
        )
        .unwrap();
        assert_eq!(filter.term_count(), 4);
        assert!(check_filter_terms(&[filter]).is_ok());
    }

    /// An unknown column has no type to coerce against; the leaf predicates take
    /// the uncoerced path instead of erroring, leaving resolution to the planner.
    #[test]
    fn unknown_column_has_no_type_and_is_left_uncoerced() {
        assert_eq!(get_column_type(&schema(), "ghost"), None);
        let expr = parse_json(r#"{"column": "ghost", "eq": 3}"#);
        assert_eq!(expr, parse_column_name("ghost").eq(lit(3i64)));
    }

    /// The comparison variants are untagged, so the payload's *field name* alone
    /// selects the predicate. A mis-ordered variant list would silently match the
    /// wrong operator, so pin each spelling.
    #[test]
    fn untagged_comparison_variants_match_by_field_name() {
        let column = parse_column_name("depth");
        assert_eq!(
            parse_json(r#"{"column": "depth", "eq": 3}"#),
            column.clone().eq(lit(3i32))
        );
        assert_eq!(
            parse_json(r#"{"column": "depth", "neq": 3}"#),
            column.clone().not_eq(lit(3i32))
        );
        assert_eq!(
            parse_json(r#"{"column": "depth", "gt": 3}"#),
            column.clone().gt(lit(3i32))
        );
        assert_eq!(
            parse_json(r#"{"column": "depth", "gt_eq": 3}"#),
            column.clone().gt_eq(lit(3i32))
        );
        assert_eq!(
            parse_json(r#"{"column": "depth", "lt": 3}"#),
            column.clone().lt(lit(3i32))
        );
        assert_eq!(
            parse_json(r#"{"column": "depth", "lt_eq": 3}"#),
            column.clone().lt_eq(lit(3i32))
        );
        // `gt_eq` *and* `lt_eq` together is a BETWEEN, not two comparisons.
        assert_eq!(
            parse_json(r#"{"column": "depth", "gt_eq": 0, "lt_eq": 10}"#),
            column.between(lit(0i32), lit(10i32))
        );
    }

    /// The legacy client spellings (`min`/`max`, `for_query_parameter`) are aliases
    /// the API still accepts; they must produce exactly the modern form's predicate.
    #[test]
    fn legacy_aliases_produce_the_same_predicate() {
        let modern = parse_json(r#"{"column": "depth", "gt_eq": 0, "lt_eq": 10}"#);
        assert_eq!(
            parse_json(r#"{"for_query_parameter": "depth", "min": 0, "max": 10}"#),
            modern
        );
        // `skip_fill_values`/`skip_missing` are the legacy names for `is_not_null`.
        let is_not_null = parse_json(r#"{"is_not_null": {"column": "depth"}}"#);
        assert_eq!(
            parse_json(r#"{"skip_fill_values": {"column": "depth"}}"#),
            is_not_null
        );
        assert_eq!(
            parse_json(r#"{"skip_missing": {"column": "depth"}}"#),
            is_not_null
        );
    }

    /// A string value on a comparison selects the string variant, so the literal
    /// stays Utf8 rather than going through the numeric coercion path.
    #[test]
    fn string_values_select_the_string_variant() {
        assert_eq!(
            parse_json(r#"{"column": "platform", "eq": "argo"}"#),
            parse_column_name("platform").eq(lit("argo"))
        );
    }

    /// An empty `and` matches every row and an empty `or` matches no row.
    #[test]
    fn empty_boolean_combinators_fold_to_their_identity() {
        assert_eq!(parse_json(r#"{"and": []}"#), lit(true));
        assert_eq!(parse_json(r#"{"or": []}"#), lit(false));
    }

    /// Nested combinators keep their structure (and their leaves' coercion), which
    /// is what makes a nested `filter` expressive enough to replace the legacy
    /// flat `filters` list.
    #[test]
    fn nested_combinators_compose_their_leaves() {
        let expr = parse_json(
            r#"{"and": [{"column": "depth", "gt": 0}, {"or": [{"is_null": {"column": "platform"}}]}]}"#,
        );
        let expected = parse_column_name("depth")
            .gt(lit(0i32))
            .and(parse_column_name("platform").is_null());
        assert_eq!(expr, expected);
    }

    /// A GeoJSON filter is rendered through the registered `ST_*` UDFs of
    /// `datafusion-spatial`; on a bare session (no spatial set) it must fail with a
    /// clear registry error rather than panic or silently drop the spatial predicate.
    /// `geo_json::tests` pins the expression itself.
    #[test]
    fn geo_json_filter_requires_the_spatial_functions() {
        let filter: Filter = serde_json::from_str(
            r#"{"longitude_column": "lon", "latitude_column": "lat",
                "geometry": {"type": "Point", "coordinates": [0.0, 0.0]}}"#,
        )
        .expect("geojson filter should deserialize");
        assert!(matches!(filter, Filter::GeoJson(_)));

        let session_ctx = SessionContext::new();
        let error = filter
            .parse(&session_ctx.state(), &schema())
            .expect_err("a bare session has no st_point");
        assert!(
            error.to_string().contains("st_point"),
            "unexpected error: {error}"
        );
    }

    /// Every column a filter tree reads, so a projection pushed to the source keeps them.
    #[test]
    fn collect_columns_reaches_every_leaf() {
        let filter: Filter = serde_json::from_str(
            r#"{"and": [
                {"column": "depth", "gt_eq": 0, "lt_eq": 10},
                {"or": [{"column": "platform", "eq": "argo"}, {"is_null": {"column": "qc"}}]},
                {"longitude_column": "lon", "latitude_column": "lat",
                 "geometry": {"type": "Point", "coordinates": [0.0, 0.0]}}
            ]}"#,
        )
        .expect("filter should deserialize");

        let mut columns = Vec::new();
        filter.collect_columns(&mut columns);

        assert_eq!(columns, vec!["depth", "platform", "qc", "lon", "lat"]);
    }

    /// Null literals in a filter payload are not accepted as comparison values —
    /// nullness is expressed with `is_null`/`is_not_null`, and a `= NULL` predicate
    /// would silently match nothing.
    #[test]
    fn null_comparison_values_are_rejected() {
        assert!(serde_json::from_str::<Filter>(r#"{"column": "depth", "eq": null}"#).is_err());
        // ...whereas the dedicated variant works and never touches the schema.
        assert_eq!(
            parse_json(r#"{"is_null": {"column": "depth"}}"#),
            parse_column_name("depth").is_null()
        );
    }

    /// Timestamps are rendered as nanosecond timestamp literals so they compare
    /// against a Timestamp column without a string cast.
    #[test]
    fn timestamp_values_become_nanosecond_literals() {
        let expr = parse_json(r#"{"column": "depth", "eq": "2024-01-01T00:00:00"}"#);
        let expected_nanos = "2024-01-01T00:00:00"
            .parse::<chrono::NaiveDateTime>()
            .unwrap()
            .and_utc()
            .timestamp_nanos_opt()
            .unwrap();
        assert_eq!(
            expr,
            parse_column_name("depth").eq(lit(ScalarValue::TimestampNanosecond(
                Some(expected_nanos),
                None
            )))
        );
    }
}
