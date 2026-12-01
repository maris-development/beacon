//! CF contiguous ragged arrays: one row for each level of each cast.

use std::ops::Range;

use indexmap::IndexMap;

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
    pub(crate) fn try_new(counts: IndexMap<String, Vec<usize>>) -> Result<RowTable, String> {
        let casts = counts
            .values()
            .next()
            .map(Vec::len)
            .ok_or("a ragged file needs an observation dimension")?;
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

    /// The cast count of the file.
    pub(crate) fn casts(&self) -> usize {
        self.rows.len() - 1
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
