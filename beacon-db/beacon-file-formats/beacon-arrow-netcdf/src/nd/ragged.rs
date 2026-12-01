//! CF contiguous ragged arrays: one row for each level of each cast.

use std::ops::Range;
use std::sync::Arc;

use arrow::array::{Array, AsArray, UInt32Array};
use arrow::datatypes::{DataType, Int64Type};
use async_trait::async_trait;
use beacon_nd_dataset::{
    Attributes, DatasetSchema, Dimension, Dimensions, Error, NdArrowArray, NdVariable, Region,
    Result, VariableInfo,
};
use indexmap::IndexMap;
use oxcdf::{AsyncNetcdfFile, AsyncVariable};

use super::attributes::attributes_of;
use super::dataset::{dimension_sizes, modeled, root_variables};
use super::variable::NetcdfVariable;
use crate::dimensions::PhonyDimensions;

/// The invented dimension of a ragged file.
const ROW: &str = "row";

/// The row count of one chunk of the `row` dimension.
const RAGGED_CHUNK_ROWS: usize = 65_536;

/// The attribute that marks a row-size variable.
const SAMPLE_DIMENSION: &str = "sample_dimension";

/// The dataset of a CF contiguous ragged file. `None` when no root variable has a
/// `sample_dimension` attribute.
pub(crate) async fn ragged_dataset_of(
    name: &str,
    file: &Arc<AsyncNetcdfFile>,
) -> Result<Option<DatasetSchema>> {
    let variables = root_variables(file);
    let phony = PhonyDimensions::of_file(file);
    let sizes = dimension_sizes(file, &phony, &variables);
    let dataset: Arc<str> = Arc::from(name);
    let wrap = |variable: &AsyncVariable<'_>| {
        NetcdfVariable::try_new(
            Arc::from(variable.name.as_str()),
            dataset.clone(),
            file.clone(),
            variable,
            &phony,
            &sizes,
        )
    };

    let mut row_sizes = Vec::new();
    let mut others = Vec::new();
    for variable in &variables {
        if variable.attribute(SAMPLE_DIMENSION).is_some() {
            let wrapped = wrap(variable).map_err(|reason| invalid(name, reason))?;
            row_sizes.push(wrapped);
        } else {
            others.push(variable);
        }
    }
    if row_sizes.is_empty() {
        return Ok(None);
    }

    let (instance, counts) = row_counts(name, &phony, &sizes, &row_sizes).await?;
    let table = Arc::new(RowTable::try_new(counts).map_err(|reason| invalid(name, reason))?);
    let rows = Dimensions::try_new([Dimension::new(ROW, table.rows())])?;

    let modeled = modeled(others.into_iter().map(|variable| {
        let result = wrap(variable)
            .and_then(|inner| RaggedVariable::try_new(inner, &instance, &table, &rows));
        (variable.name.clone(), result)
    }));
    Ok(Some(
        DatasetSchema::try_new(name, rows, modeled)?
            .with_attributes(attributes_of(file.attributes()))
            .with_invented_dimensions(vec![Arc::from(ROW)]),
    ))
}

/// The instance dimension and the level count of each cast, for each observation dimension.
async fn row_counts(
    name: &str,
    phony: &PhonyDimensions,
    sizes: &IndexMap<String, usize>,
    row_sizes: &[NetcdfVariable],
) -> Result<(String, IndexMap<String, Vec<usize>>)> {
    let mut instance: Option<String> = None;
    let mut counts = IndexMap::new();
    for variable in row_sizes {
        let names = variable.dimensions().names();
        let [dimension] = names.as_slice() else {
            return Err(unsupported(
                name,
                format!("the row-size variable '{}' is not 1-D", variable.name()),
            ));
        };
        let dimension = dimension.to_string();
        match &instance {
            Some(first) if *first != dimension => {
                return Err(unsupported(
                    name,
                    format!(
                        "the row-size variables are on the dimensions '{first}' and '{dimension}'; a ragged file needs one instance dimension"
                    ),
                ));
            }
            Some(_) => {}
            None => instance = Some(dimension),
        }

        let sample = variable
            .attributes()
            .get_str(SAMPLE_DIMENSION)
            .map(|sample| phony.apply(&[sample.to_string()]))
            .and_then(|names| names.into_iter().next())
            .ok_or_else(|| {
                invalid(
                    name,
                    format!(
                        "the '{SAMPLE_DIMENSION}' of '{}' is not text",
                        variable.name()
                    ),
                )
            })?;
        let values = variable.read(&Region::full(variable.dimensions())).await?;
        let levels = levels_of(name, variable.name(), values.values())?;
        let stored = sizes.get(&sample).copied().unwrap_or(0);
        // A count lost to the decode moves each later cast, so the sum must match exactly.
        let total = levels
            .iter()
            .try_fold(0usize, |total, &count| total.checked_add(count));
        if total != Some(stored) {
            return Err(invalid(
                name,
                format!(
                    "the row sizes of '{}' do not sum to the {stored} values of '{sample}'",
                    variable.name()
                ),
            ));
        }
        if counts.insert(sample.clone(), levels).is_some() {
            return Err(invalid(
                name,
                format!("two row-size variables name the dimension '{sample}'"),
            ));
        }
    }
    let instance = instance.unwrap_or_default();
    Ok((instance, counts))
}

/// The level count of each cast. A null count is 0.
fn levels_of(name: &str, variable: &str, values: &Arc<dyn Array>) -> Result<Vec<usize>> {
    if !values.data_type().is_integer() {
        return Err(invalid(
            name,
            format!(
                "the row-size variable '{variable}' has the type {}, not an integer type",
                values.data_type()
            ),
        ));
    }
    let wide = arrow::compute::cast(values, &DataType::Int64)?;
    wide.as_primitive::<Int64Type>()
        .iter()
        .map(|count| match count {
            None => Ok(0),
            Some(count) => usize::try_from(count).map_err(|_| {
                invalid(
                    name,
                    format!("the row-size variable '{variable}' holds the count {count}"),
                )
            }),
        })
        .collect()
}

fn invalid(dataset: &str, reason: String) -> Error {
    Error::Invalid {
        dataset: dataset.to_string(),
        reason,
    }
}

fn unsupported(dataset: &str, reason: String) -> Error {
    Error::Unsupported {
        dataset: dataset.to_string(),
        reason,
    }
}

/// Where the rows of a variable come from.
#[derive(Debug)]
enum Kind {
    /// A rank-0 variable: it stays as it is.
    Scalar,
    /// One value for each cast, repeated on each row of the cast.
    Cast,
    /// One value for each level, on this observation dimension.
    Observation(String),
}

/// A variable of a ragged file on the `row` dimension.
#[derive(Debug)]
struct RaggedVariable {
    inner: NetcdfVariable,
    kind: Kind,
    table: Arc<RowTable>,
    info: VariableInfo,
}

impl RaggedVariable {
    /// `Err` with a reason when `inner` is not on the instance or an observation dimension.
    fn try_new(
        inner: NetcdfVariable,
        instance: &str,
        table: &Arc<RowTable>,
        rows: &Dimensions,
    ) -> std::result::Result<Arc<dyn NdVariable>, String> {
        let names = inner.dimensions().names();
        let kind = match names.as_slice() {
            [] => Kind::Scalar,
            [dimension] if *dimension == instance => Kind::Cast,
            [dimension] if table.observations.contains_key(*dimension) => {
                Kind::Observation(dimension.to_string())
            }
            other => {
                return Err(format!(
                    "the dimensions {other:?} are not the instance dimension or an observation dimension"
                ))
            }
        };
        if matches!(kind, Kind::Scalar) {
            return Ok(Arc::new(inner));
        }
        let chunk = RAGGED_CHUNK_ROWS.min(table.rows()).max(1);
        let info = VariableInfo::new(
            Arc::from(inner.name()),
            inner.data_type().clone(),
            rows.clone(),
        )
        .with_chunk_shape(vec![chunk])
        .with_attributes(inner.attributes().clone());
        Ok(Arc::new(RaggedVariable {
            inner,
            kind,
            table: table.clone(),
            info,
        }))
    }
}

#[async_trait]
impl NdVariable for RaggedVariable {
    fn name(&self) -> &str {
        &self.info.name
    }

    fn data_type(&self) -> &DataType {
        &self.info.data_type
    }

    fn dimensions(&self) -> &Dimensions {
        &self.info.dimensions
    }

    fn chunk_shape(&self) -> Option<&[usize]> {
        self.info.chunk_shape.as_deref()
    }

    fn attributes(&self) -> &Attributes {
        &self.info.attributes
    }

    fn supplies_range(&self) -> bool {
        // Like a gridded data variable, an observation variable costs a full read.
        !matches!(self.kind, Kind::Observation(_))
    }

    async fn read(&self, region: &Region) -> Result<NdArrowArray> {
        region.check(self.name(), self.dimensions())?;
        let (start, len) = (region.start()[0], region.shape()[0]);
        let (range, indices) = match &self.kind {
            Kind::Observation(dimension) => self.table.observation_indices(dimension, start, len),
            _ => {
                let (range, indices) = self.table.cast_indices(start, len);
                (range, indices.into_iter().map(Some).collect())
            }
        };
        let read = self
            .inner
            .read(&Region::new(vec![range.start], vec![range.len()]))
            .await?;
        let (values, _, attributes) = read.into_parts();
        let values = arrow::compute::take(values.as_ref(), &UInt32Array::from(indices), None)?;
        let dimensions = Dimensions::try_new([Dimension::new(ROW, len)])?;
        Ok(NdArrowArray::try_new(values, dimensions)?.with_attributes(attributes))
    }
}

/// The rows of a ragged file: each cast gets the most levels of its observation dimensions.
#[derive(Debug)]
pub(crate) struct RowTable {
    /// The first row of each cast, and the row count at the end.
    rows: Vec<usize>,
    /// For each observation dimension: the level count and the first observation of each cast.
    observations: IndexMap<String, Observations>,
}

#[derive(Debug)]
struct Observations {
    counts: Vec<usize>,
    offsets: Vec<usize>,
}

impl RowTable {
    /// A table from the level count of each cast, for each observation dimension.
    pub(crate) fn try_new(
        counts: IndexMap<String, Vec<usize>>,
    ) -> std::result::Result<RowTable, String> {
        let casts = counts
            .values()
            .next()
            .map(Vec::len)
            .ok_or_else(|| "a ragged file needs an observation dimension".to_string())?;
        if let Some((name, other)) = counts.iter().find(|(_, other)| other.len() != casts) {
            return Err(format!(
                "the observation dimension '{name}' has {} casts, not {casts}",
                other.len()
            ));
        }

        let mut rows = Vec::with_capacity(casts + 1);
        rows.push(0);
        for cast in 0..casts {
            let levels = counts.values().map(|other| other[cast]).max().unwrap_or(0);
            rows.push(rows[cast] + levels);
        }
        let observations = counts
            .into_iter()
            .map(|(name, counts)| {
                let offsets = offsets(&counts);
                (name, Observations { counts, offsets })
            })
            .collect();
        Ok(RowTable { rows, observations })
    }

    /// The row count of the file.
    pub(crate) fn rows(&self) -> usize {
        self.rows[self.rows.len() - 1]
    }

    /// The casts that hold rows `start..start + len`, and the cast of each row inside that range.
    pub(crate) fn cast_indices(&self, start: usize, len: usize) -> (Range<usize>, Vec<u32>) {
        let first = self.cast_of(start);
        let mut cast = first;
        let mut indices = Vec::with_capacity(len);
        for row in start..start + len {
            while self.rows[cast + 1] <= row {
                cast += 1;
            }
            indices.push((cast - first) as u32);
        }
        let end = if len == 0 { first } else { cast + 1 };
        (first..end, indices)
    }

    /// The observations of `dimension` that rows `start..start + len` read, and the
    /// observation of each row inside that range. `None` past the level count of a cast.
    ///
    /// # Panics
    ///
    /// When `dimension` is not an observation dimension of the table.
    pub(crate) fn observation_indices(
        &self,
        dimension: &str,
        start: usize,
        len: usize,
    ) -> (Range<usize>, Vec<Option<u32>>) {
        let observations = &self.observations[dimension];
        let (casts, cast_of_row) = self.cast_indices(start, len);
        let absolute: Vec<Option<usize>> = (start..start + len)
            .zip(&cast_of_row)
            .map(|(row, &relative)| {
                let cast = casts.start + relative as usize;
                let level = row - self.rows[cast];
                (level < observations.counts[cast]).then(|| observations.offsets[cast] + level)
            })
            .collect();
        // The observations rise with the rows, so the first and the last bound the range.
        let first = absolute.iter().flatten().next().copied();
        let last = absolute.iter().flatten().next_back().copied();
        let range = match (first, last) {
            (Some(first), Some(last)) => first..last + 1,
            _ => {
                let at = observations.offsets[casts.start];
                at..at
            }
        };
        let indices = absolute
            .into_iter()
            .map(|index| index.map(|index| (index - range.start) as u32))
            .collect();
        (range, indices)
    }

    /// The cast of `row`. A cast with no row is never the answer.
    fn cast_of(&self, row: usize) -> usize {
        self.rows.partition_point(|&first| first <= row) - 1
    }
}

/// The running sum of `counts`, with a leading 0.
fn offsets(counts: &[usize]) -> Vec<usize> {
    let mut offsets = Vec::with_capacity(counts.len() + 1);
    offsets.push(0);
    for &count in counts {
        offsets.push(offsets[offsets.len() - 1] + count);
    }
    offsets
}

#[cfg(test)]
mod tests {
    use indexmap::IndexMap;

    use super::RowTable;

    /// Three casts. The middle cast has no level.
    fn table() -> RowTable {
        let mut counts = IndexMap::new();
        counts.insert("z".to_string(), vec![2, 0, 3]);
        counts.insert("s".to_string(), vec![1, 0, 3]);
        RowTable::try_new(counts).unwrap()
    }

    #[test]
    fn the_rows_are_the_max_count_of_each_cast() {
        assert_eq!(table().rows(), 5);
    }

    #[test]
    fn a_cast_with_zero_rows_gives_no_row() {
        assert_eq!(table().cast_indices(0, 5), (0..3, vec![0, 0, 2, 2, 2]));
    }

    #[test]
    fn a_read_inside_a_cast_aligns_values() {
        assert_eq!(
            table().observation_indices("s", 1, 3),
            (1..3, vec![None, Some(0), Some(1)])
        );
        assert_eq!(table().cast_indices(1, 3), (0..3, vec![0, 2, 2]));
    }

    #[test]
    fn an_empty_read_gives_no_index() {
        assert_eq!(table().cast_indices(5, 0), (3..3, vec![]));
        assert_eq!(table().observation_indices("z", 5, 0), (5..5, vec![]));
    }

    #[test]
    fn counts_of_different_lengths_are_an_error() {
        let mut counts = IndexMap::new();
        counts.insert("z".to_string(), vec![2, 0, 3]);
        counts.insert("s".to_string(), vec![1, 0]);
        assert!(RowTable::try_new(counts).is_err());
    }
}
