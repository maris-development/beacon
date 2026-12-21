//! Decodes the geometry columns of a GeoParquet batch to native GeoArrow.
//!
//! This does the work of geoparquet's `GeoParquetRecordBatchStream`, with one
//! fast path. A WKB column of 2D points decodes straight into the x and y
//! buffers. The general WKB parser first collects each geometry into a list,
//! and builds the point array from that list. For 59M points the fast path
//! takes the decode from about 408 ms to 134 ms.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow::array::{ArrayAccessor, ArrayRef, AsArray, RecordBatch, RecordBatchOptions};
use arrow::buffer::ScalarBuffer;
use arrow::datatypes::{DataType, Field, SchemaRef};
use arrow::error::ArrowError;
use datafusion::error::DataFusionError;
use futures::Stream;
use geoarrow_array::GeoArrowArray;
use geoarrow_array::array::{
    CoordBuffer, LargeWkbArray, PointArray, SeparatedCoordBuffer, WkbArray, WkbViewArray,
    from_arrow_array,
};
use geoarrow_array::cast::from_wkb;
use geoarrow_schema::{CoordType, Dimension, GeoArrowType, PointType, WkbType};

/// The byte length of a 2D WKB point: order byte, type, x, y.
const WKB_POINT_LEN: usize = 21;

/// Wraps a stream of raw Parquet batches and decodes each to `target`.
///
/// `target` holds the same columns as the raw batches, in the same order.
/// Only the type and metadata of a geometry column differ.
pub(crate) struct GeoArrowBatches<S> {
    inner: S,
    target: SchemaRef,
}

impl<S> GeoArrowBatches<S> {
    pub(crate) fn new(inner: S, target: SchemaRef) -> Self {
        Self { inner, target }
    }
}

impl<S, E> Stream for GeoArrowBatches<S>
where
    S: Stream<Item = Result<RecordBatch, E>> + Unpin,
    E: std::error::Error + Send + Sync + 'static,
{
    type Item = Result<RecordBatch, DataFusionError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                let decoded = decode_batch(&batch, &self.target).map_err(DataFusionError::from);
                Poll::Ready(Some(decoded))
            }
            Poll::Ready(Some(Err(error))) => {
                Poll::Ready(Some(Err(DataFusionError::External(Box::new(error)))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// `batch` with each column whose type or metadata differs from `target`
/// decoded to the target type.
pub(crate) fn decode_batch(
    batch: &RecordBatch,
    target: &SchemaRef,
) -> Result<RecordBatch, ArrowError> {
    let source = batch.schema_ref();
    if source.fields().len() != target.fields().len() {
        return Err(ArrowError::SchemaError(format!(
            "GeoParquet batch has {} columns, the target schema {}",
            source.fields().len(),
            target.fields().len()
        )));
    }
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (index, target_field) in target.fields().iter().enumerate() {
        let source_field = source.field(index);
        let column = batch.column(index);
        if source_field.name() != target_field.name() {
            return Err(ArrowError::SchemaError(format!(
                "GeoParquet column {index} is {}, the target schema names {}",
                source_field.name(),
                target_field.name()
            )));
        }
        if source_field.data_type() == target_field.data_type()
            && source_field.metadata() == target_field.metadata()
        {
            columns.push(Arc::clone(column));
        } else {
            columns.push(decode_column(column, source_field, target_field)?);
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(target), columns, &options)
}

fn decode_column(
    column: &ArrayRef,
    source_field: &Field,
    target_field: &Field,
) -> Result<ArrayRef, ArrowError> {
    let target_type = GeoArrowType::from_arrow_field(target_field)?;
    let points = plain_point_type(&target_type);
    match source_field.data_type() {
        DataType::Binary => {
            let wkb = column.as_binary::<i32>();
            if let Some(typ) = points
                && let Some(decoded) = wkb_points(wkb, typ)?
            {
                return Ok(decoded);
            }
            let wkb = WkbArray::try_from((column.as_ref(), wkb_type(&target_type)))?;
            Ok(from_wkb(&wkb, target_type)?.to_array_ref())
        }
        DataType::LargeBinary => {
            let wkb = column.as_binary::<i64>();
            if let Some(typ) = points
                && let Some(decoded) = wkb_points(wkb, typ)?
            {
                return Ok(decoded);
            }
            let wkb = LargeWkbArray::try_from((column.as_ref(), wkb_type(&target_type)))?;
            Ok(from_wkb(&wkb, target_type)?.to_array_ref())
        }
        DataType::BinaryView => {
            let wkb = column.as_binary_view();
            if let Some(typ) = points
                && let Some(decoded) = wkb_points(wkb, typ)?
            {
                return Ok(decoded);
            }
            let wkb = WkbViewArray::try_from((column.as_ref(), wkb_type(&target_type)))?;
            Ok(from_wkb(&wkb, target_type)?.to_array_ref())
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Err(ArrowError::SchemaError(
            "WKT geometry is not supported in GeoParquet".to_string(),
        )),
        // A native GeoArrow column: the data stays, the field carries the type.
        _ => Ok(from_arrow_array(column.as_ref(), target_field)?.to_array_ref()),
    }
}

/// The point type of `target`, when it is 2D with separated coordinates.
fn plain_point_type(target: &GeoArrowType) -> Option<&PointType> {
    match target {
        GeoArrowType::Point(typ)
            if typ.dimension() == Dimension::XY && typ.coord_type() == CoordType::Separated =>
        {
            Some(typ)
        }
        _ => None,
    }
}

fn wkb_type(target: &GeoArrowType) -> WkbType {
    WkbType::new(target.metadata().clone())
}

/// Decodes `wkb` as 2D points, or gives `None` when a value is anything else.
///
/// The caller then uses the general parser, which also handles empty, 3D and
/// EWKB values.
fn wkb_points<'a, A>(wkb: A, typ: &PointType) -> Result<Option<ArrayRef>, ArrowError>
where
    A: ArrayAccessor<Item = &'a [u8]>,
{
    let len = wkb.len();
    let mut xs = Vec::with_capacity(len);
    let mut ys = Vec::with_capacity(len);
    for row in 0..len {
        if wkb.is_null(row) {
            xs.push(0.0);
            ys.push(0.0);
            continue;
        }
        match point_xy(wkb.value(row)) {
            Some([x, y]) => {
                xs.push(x);
                ys.push(y);
            }
            None => return Ok(None),
        }
    }
    let coords = SeparatedCoordBuffer::from_vec(
        vec![ScalarBuffer::from(xs), ScalarBuffer::from(ys)],
        Dimension::XY,
    )?;
    let points = PointArray::new(
        CoordBuffer::Separated(coords),
        wkb.logical_nulls(),
        typ.metadata().clone(),
    );
    Ok(Some(points.into_array_ref()))
}

/// The x and y of a 2D WKB point, in either byte order.
fn point_xy(wkb: &[u8]) -> Option<[f64; 2]> {
    if wkb.len() != WKB_POINT_LEN {
        return None;
    }
    let kind: [u8; 4] = wkb[1..5].try_into().ok()?;
    let x: [u8; 8] = wkb[5..13].try_into().ok()?;
    let y: [u8; 8] = wkb[13..21].try_into().ok()?;
    match wkb[0] {
        1 if u32::from_le_bytes(kind) == 1 => Some([f64::from_le_bytes(x), f64::from_le_bytes(y)]),
        0 if u32::from_be_bytes(kind) == 1 => Some([f64::from_be_bytes(x), f64::from_be_bytes(y)]),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, BinaryArray};
    use arrow::datatypes::Float64Type;
    use geoarrow_schema::Metadata;

    fn le_point(x: f64, y: f64) -> Vec<u8> {
        let mut wkb = vec![1u8];
        wkb.extend_from_slice(&1u32.to_le_bytes());
        wkb.extend_from_slice(&x.to_le_bytes());
        wkb.extend_from_slice(&y.to_le_bytes());
        wkb
    }

    fn be_point(x: f64, y: f64) -> Vec<u8> {
        let mut wkb = vec![0u8];
        wkb.extend_from_slice(&1u32.to_be_bytes());
        wkb.extend_from_slice(&x.to_be_bytes());
        wkb.extend_from_slice(&y.to_be_bytes());
        wkb
    }

    fn point_type() -> PointType {
        PointType::new(Dimension::XY, Arc::new(Metadata::default()))
            .with_coord_type(CoordType::Separated)
    }

    fn coords(array: &ArrayRef) -> Vec<Option<(f64, f64)>> {
        let points = array.as_struct();
        let xs = points.column(0).as_primitive::<Float64Type>();
        let ys = points.column(1).as_primitive::<Float64Type>();
        let mut out = Vec::new();
        for row in 0..points.len() {
            if points.is_null(row) {
                out.push(None);
            } else {
                out.push(Some((xs.value(row), ys.value(row))));
            }
        }
        out
    }

    #[test]
    fn both_byte_orders_and_nulls_decode() {
        let le = le_point(1.5, -2.0);
        let be = be_point(3.0, 4.25);
        let wkb = BinaryArray::from(vec![Some(le.as_slice()), None, Some(be.as_slice())]);
        let decoded = wkb_points(&wkb, &point_type()).unwrap().unwrap();
        assert_eq!(
            coords(&decoded),
            vec![Some((1.5, -2.0)), None, Some((3.0, 4.25))]
        );
    }

    #[test]
    fn a_value_that_is_not_a_2d_point_uses_the_general_parser() {
        let point = le_point(1.0, 2.0);
        // A 3D point: type 1001 and one more coordinate.
        let mut z = vec![1u8];
        z.extend_from_slice(&1001u32.to_le_bytes());
        for value in [1.0f64, 2.0, 3.0] {
            z.extend_from_slice(&value.to_le_bytes());
        }
        let wkb = BinaryArray::from(vec![Some(point.as_slice()), Some(z.as_slice())]);
        assert!(wkb_points(&wkb, &point_type()).unwrap().is_none());
    }

    #[test]
    fn the_fast_path_matches_the_general_parser() {
        let mut values = Vec::new();
        for row in 0..100 {
            if row % 7 == 0 {
                values.push(None);
            } else {
                values.push(Some(le_point(row as f64 * 0.5, -(row as f64))));
            }
        }
        let mut refs = Vec::new();
        for value in &values {
            refs.push(value.as_deref());
        }
        let binary: ArrayRef = Arc::new(BinaryArray::from(refs));
        let fast = wkb_points(binary.as_binary::<i32>(), &point_type())
            .unwrap()
            .unwrap();
        let general_type = GeoArrowType::Point(point_type());
        let wkb = WkbArray::try_from((binary.as_ref(), wkb_type(&general_type))).unwrap();
        let general = from_wkb(&wkb, general_type).unwrap().to_array_ref();
        assert_eq!(fast.data_type(), general.data_type());
        assert_eq!(coords(&fast), coords(&general));
    }
}
