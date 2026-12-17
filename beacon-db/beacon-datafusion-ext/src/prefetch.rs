//! Row group read-ahead for Parquet files.
//!
//! A Parquet scan reads one row group at a time: it requests the column chunks
//! of a row group, decodes them, and only then requests the next. On a remote
//! store each request waits one round trip, so a scan with small row groups is
//! bound by latency, not by bandwidth. [`PrefetchReader`] requests the column
//! chunks of the next row groups while the current one decodes.
//!
//! The read-ahead gives nothing on a local disk. A table turns it on with an
//! option, so the store type decides nothing here.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use datafusion::datasource::listing::{FileRange, PartitionedFile};
use datafusion::datasource::physical_plan::{
    FileScanConfig, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::{ParquetError, Result as ParquetResult};
use datafusion::parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::task::{AbortHandle, JoinHandle};

/// How far a [`PrefetchReader`] reads ahead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrefetchOptions {
    /// The most row groups in flight after the one that decodes.
    pub row_groups: usize,
    /// The most bytes in flight after the row group that decodes.
    pub bytes: u64,
    /// Two column chunks of a row group with a smaller gap between them are one request.
    pub coalesce: u64,
    /// True when the columns after a row filter are read ahead only while the
    /// filter keeps rows in at least half of the row groups. False reads ahead
    /// every column the scan reads.
    pub lead_columns: bool,
}

impl PrefetchOptions {
    /// The read-ahead for a remote store.
    ///
    /// A scan of a file in an S3 bucket with many small row groups waits on
    /// round trips, not on bandwidth. Up to 8 row groups in flight hide that
    /// wait. The gap of 64 KiB keeps a merged request from fetching columns
    /// the scan does not read.
    pub const REMOTE: Self = Self {
        row_groups: 8,
        bytes: 64 * 1024 * 1024,
        coalesce: 64 * 1024,
        lead_columns: true,
    };

    /// The same options, with the lead column rule on or off.
    pub const fn with_lead_columns(mut self, lead_columns: bool) -> Self {
        self.lead_columns = lead_columns;
        self
    }
}

/// The row groups a reader reads, set by a caller that knows them.
///
/// A caller that prunes row groups itself sets the exact list, and the reader
/// reads ahead only those. Without it the reader takes the row groups of its
/// byte range, and reads ahead only while the scan reads them in sequence.
#[derive(Debug, Default, Clone)]
pub struct PrefetchPlan(Arc<OnceLock<Vec<usize>>>);

impl PrefetchPlan {
    /// A plan with no row groups set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the row groups the scan reads, in read order. A second call has no effect.
    pub fn set(&self, row_groups: Vec<usize>) {
        let _ = self.0.set(row_groups);
    }

    fn get(&self) -> Option<&Vec<usize>> {
        self.0.get()
    }
}

/// The result of one span fetch. The error is text, so that it can be cloned.
type SpanResult = Result<Bytes, String>;

/// One request in flight or done: a byte range that holds whole column chunks.
struct Span {
    range: Range<u64>,
    columns: Vec<usize>,
    bytes: Shared<BoxFuture<'static, SpanResult>>,
    abort: AbortHandle,
}

/// The end of the last column chunk of a file. Bloom filters and page indexes follow it.
fn data_end(metadata: &ParquetMetaData) -> u64 {
    let mut end = 0;
    for row_group in metadata.row_groups() {
        for column in row_group.columns() {
            let (offset, length) = column.byte_range();
            end = end.max(offset + length);
        }
    }
    end
}

/// The byte ranges of the column chunks of a file.
struct Layout {
    /// Per row group, the byte range of each column chunk.
    chunks: Vec<Vec<Range<u64>>>,
    /// Each row group's byte range, as (start, end, row group), by start.
    row_groups: Vec<(u64, u64, usize)>,
}

impl Layout {
    fn new(metadata: &ParquetMetaData) -> Self {
        let mut chunks = Vec::with_capacity(metadata.num_row_groups());
        let mut row_groups = Vec::with_capacity(metadata.num_row_groups());
        for (index, row_group) in metadata.row_groups().iter().enumerate() {
            let mut columns = Vec::with_capacity(row_group.num_columns());
            let mut start = u64::MAX;
            let mut end = 0;
            for column in row_group.columns() {
                let (offset, length) = column.byte_range();
                columns.push(offset..offset + length);
                start = start.min(offset);
                end = end.max(offset + length);
            }
            if start < end {
                row_groups.push((start, end, index));
            }
            chunks.push(columns);
        }
        row_groups.sort_unstable();
        Self { chunks, row_groups }
    }

    /// The row group and column chunk that hold all of `range`.
    fn locate(&self, range: &Range<u64>) -> Option<(usize, usize)> {
        // The last row group that starts at or before the range.
        let mut low = 0;
        let mut high = self.row_groups.len();
        while low < high {
            let middle = (low + high) / 2;
            if self.row_groups[middle].0 <= range.start {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        let (start, end, row_group) = *self.row_groups.get(low.checked_sub(1)?)?;
        if range.start < start || range.end > end {
            return None;
        }
        for (column, chunk) in self.chunks[row_group].iter().enumerate() {
            if chunk.start <= range.start && range.end <= chunk.end {
                return Some((row_group, column));
            }
        }
        None
    }
}

/// The read-ahead state, built at the first data request.
struct State {
    layout: Layout,
    /// The row groups in read order.
    order: Vec<usize>,
    /// Per row group, its index in `order`.
    position: Vec<Option<usize>>,
    /// True when `order` is the exact list of the scan.
    exact: bool,
    /// Per column, true when the scan requested it.
    columns: Vec<bool>,
    /// Per column, true when the scan read only part of a chunk of it.
    sparse: Vec<bool>,
    /// Per column, true when the first request at a row group held it. These are
    /// the row filter columns, or all columns of a scan with no row filter.
    lead: Vec<bool>,
    /// The row groups the scan started to read.
    visits: usize,
    /// The row groups where the scan then read other columns: the filter kept rows.
    follows: usize,
    /// True when the current row group already counts in `follows`.
    followed: bool,
    /// The position of the row group of the last request.
    last: Option<usize>,
    /// The spans of each position in `order`.
    spans: BTreeMap<usize, Vec<Span>>,
    /// The positions whose spans served a request.
    used: BTreeSet<usize>,
    /// How many row groups to read ahead now.
    window: usize,
}

/// An [`AsyncFileReader`] that reads the next row groups ahead.
///
/// It learns which columns the scan reads from the requests. A row filter
/// first requests its own columns and then the other columns of the same row
/// group, so the next row groups get the union of the two. A column that the scan
/// reads page by page, such as an output column after a selective row filter,
/// is not read ahead. A request that no span holds, such as the footer or a
/// page index, goes to the inner reader.
pub struct PrefetchReader {
    inner: Box<dyn AsyncFileReader>,
    store: Arc<dyn ObjectStore>,
    location: Path,
    range: Option<Range<u64>>,
    options: PrefetchOptions,
    plan: PrefetchPlan,
    metadata: Option<Arc<ParquetMetaData>>,
    state: Option<State>,
}

impl fmt::Debug for PrefetchReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrefetchReader")
            .field("location", &self.location)
            .field("range", &self.range)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl PrefetchReader {
    /// A reader of the file at `location` in `store`.
    ///
    /// `inner` reads the footer and every range no span holds. `range` is the
    /// byte range of the scan partition: the reader reads ahead only the row
    /// groups whose first page starts in it.
    pub fn new(
        inner: Box<dyn AsyncFileReader>,
        store: Arc<dyn ObjectStore>,
        location: Path,
        range: Option<Range<u64>>,
        options: PrefetchOptions,
    ) -> Self {
        Self {
            inner,
            store,
            location,
            range,
            options,
            plan: PrefetchPlan::new(),
            metadata: None,
            state: None,
        }
    }

    /// Use the decoded footer of the file, for a caller that does not call `get_metadata`.
    pub fn with_metadata(mut self, metadata: Arc<ParquetMetaData>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Read ahead the row groups of `plan`, when the caller sets them.
    pub fn with_plan(mut self, plan: PrefetchPlan) -> Self {
        self.plan = plan;
        self
    }

    fn build_state(&self) -> Option<State> {
        let metadata = self.metadata.as_ref()?;
        let (order, exact) = match self.plan.get() {
            Some(order) => (order.clone(), true),
            None => (
                row_groups_in_range(metadata.row_groups(), self.range.as_ref()),
                false,
            ),
        };
        let mut position = vec![None; metadata.num_row_groups()];
        for (index, row_group) in order.iter().enumerate() {
            if let Some(slot) = position.get_mut(*row_group) {
                *slot = Some(index);
            }
        }
        let columns = metadata.file_metadata().schema_descr().num_columns();
        Some(State {
            layout: Layout::new(metadata),
            order,
            position,
            exact,
            columns: vec![false; columns],
            sparse: vec![false; columns],
            lead: vec![false; columns],
            visits: 0,
            follows: 0,
            followed: false,
            last: None,
            spans: BTreeMap::new(),
            used: BTreeSet::new(),
            window: if exact { self.options.row_groups } else { 1 },
        })
    }

    async fn read_ranges(&mut self, ranges: Vec<Range<u64>>) -> ParquetResult<Vec<Bytes>> {
        if self.state.is_none() {
            // A caller can hand the footer to the builder and never call `get_metadata`.
            // DataFusion's inner reader then answers from its metadata cache.
            if self.metadata.is_none()
                && let Ok(metadata) = self.inner.get_metadata(None).await
            {
                self.metadata = Some(metadata);
            }
            // Bloom filter reads come before the caller sets the row groups of the
            // scan, so they must not fix the state.
            if let Some(metadata) = &self.metadata {
                let end = data_end(metadata);
                let mut past_data = true;
                for range in &ranges {
                    past_data &= range.start >= end;
                }
                if past_data {
                    return self.inner.get_byte_ranges(ranges).await;
                }
            }
            self.state = self.build_state();
        }
        let runtime = tokio::runtime::Handle::try_current().ok();
        let (Some(state), Some(runtime)) = (self.state.as_mut(), runtime) else {
            return self.inner.get_byte_ranges(ranges).await;
        };

        // Learn the columns of the request, and find its row group.
        let mut current = None;
        let mut requested = Vec::new();
        // The bytes requested of each column chunk.
        let mut touched: Vec<((usize, usize), u64)> = Vec::new();
        for range in &ranges {
            if let Some((row_group, column)) = state.layout.locate(range) {
                state.columns[column] = true;
                requested.push(column);
                let mut found = false;
                for (chunk, bytes) in touched.iter_mut() {
                    if *chunk == (row_group, column) {
                        *bytes += range.end - range.start;
                        found = true;
                    }
                }
                if !found {
                    touched.push(((row_group, column), range.end - range.start));
                }
                if let Some(position) = state.position[row_group] {
                    current = match current {
                        Some(earlier) if earlier < position => Some(earlier),
                        _ => Some(position),
                    };
                }
            }
        }

        // A column of which the scan reads less than half a chunk is read page by
        // page. Read-ahead of whole chunks would fetch pages the scan skips.
        for ((row_group, column), bytes) in &touched {
            let chunk = &state.layout.chunks[*row_group][*column];
            if bytes * 2 < chunk.end - chunk.start {
                state.sparse[*column] = true;
            }
        }

        if let Some(position) = current {
            learn_lead_columns(state, position, &requested);
            // Without the exact row groups of the scan, read ahead only while the
            // scan reads row groups in sequence. A scan that skips row groups
            // would leave read-ahead unused.
            let in_sequence = match state.last {
                None => false,
                Some(last) => position == last || position == last + 1,
            };
            state.last = Some(position);
            settle(state, position, self.options.row_groups);
            if state.exact || in_sequence {
                let fetch = SpanFetch {
                    store: &self.store,
                    location: &self.location,
                    runtime: &runtime,
                    options: &self.options,
                };
                read_ahead(state, position, &fetch);
            }
        }

        // Serve each range from a span, or collect it for the inner reader.
        let mut results: Vec<Option<Bytes>> = vec![None; ranges.len()];
        let mut missed = Vec::new();
        let mut missed_index = Vec::new();
        for (index, range) in ranges.iter().enumerate() {
            match find_span(state, range) {
                Some((bytes, start, position)) => {
                    state.used.insert(position);
                    let data = bytes.await.map_err(ParquetError::General)?;
                    let from = usize::try_from(range.start - start).unwrap_or(usize::MAX);
                    let to = usize::try_from(range.end - start).unwrap_or(usize::MAX);
                    if to > data.len() {
                        return Err(ParquetError::EOF(format!(
                            "prefetched {} bytes, need {to}",
                            data.len()
                        )));
                    }
                    results[index] = Some(data.slice(from..to));
                }
                None => {
                    missed.push(range.clone());
                    missed_index.push(index);
                }
            }
        }
        if !missed.is_empty() {
            let fetched = self.inner.get_byte_ranges(missed).await?;
            for (index, data) in missed_index.into_iter().zip(fetched) {
                results[index] = Some(data);
            }
        }
        let mut out = Vec::with_capacity(results.len());
        for result in results {
            match result {
                Some(data) => out.push(data),
                None => return Err(ParquetError::General("a byte range was not read".into())),
            }
        }
        Ok(out)
    }

    async fn read_one(&mut self, range: Range<u64>) -> ParquetResult<Bytes> {
        let mut data = self.read_ranges(vec![range]).await?;
        match data.pop() {
            Some(bytes) => Ok(bytes),
            None => Err(ParquetError::General("a byte range was not read".into())),
        }
    }

    async fn read_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> ParquetResult<Arc<ParquetMetaData>> {
        let metadata = self.inner.get_metadata(options).await?;
        if self.metadata.is_none() {
            self.metadata = Some(Arc::clone(&metadata));
        }
        Ok(metadata)
    }
}

impl AsyncFileReader for PrefetchReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.read_one(range).boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.read_ranges(ranges).boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        self.read_metadata(options).boxed()
    }
}

impl Drop for PrefetchReader {
    fn drop(&mut self) {
        if let Some(state) = &self.state {
            for spans in state.spans.values() {
                for span in spans {
                    span.abort.abort();
                }
            }
        }
    }
}

/// A [`ParquetFileReaderFactory`] that wraps each reader of another factory in a [`PrefetchReader`].
#[derive(Debug)]
pub struct PrefetchReaderFactory {
    inner: Arc<dyn ParquetFileReaderFactory>,
    store: Arc<dyn ObjectStore>,
    options: PrefetchOptions,
}

impl PrefetchReaderFactory {
    pub fn new(
        inner: Arc<dyn ParquetFileReaderFactory>,
        store: Arc<dyn ObjectStore>,
        options: PrefetchOptions,
    ) -> Self {
        Self {
            inner,
            store,
            options,
        }
    }
}

impl ParquetFileReaderFactory for PrefetchReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> datafusion::error::Result<Box<dyn AsyncFileReader + Send>> {
        let location = partitioned_file.object_meta.location.clone();
        let range = byte_range(partitioned_file.range.as_ref());
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(PrefetchReader::new(
            inner,
            Arc::clone(&self.store),
            location,
            range,
            self.options,
        )))
    }
}

/// `plan` with read-ahead, when it is a DataFusion Parquet scan.
///
/// The scan keeps its own reader factory, with its metadata cache, for the
/// footer and for every range that read-ahead does not hold. Any other plan,
/// or a scan with no reader factory, comes back unchanged.
pub fn parquet_scan_with_read_ahead(
    plan: Arc<dyn ExecutionPlan>,
    store: Arc<dyn ObjectStore>,
    options: PrefetchOptions,
) -> Arc<dyn ExecutionPlan> {
    let Some(exec) = plan.downcast_ref::<DataSourceExec>() else {
        return plan;
    };
    let Some(config) = exec.data_source().downcast_ref::<FileScanConfig>() else {
        return plan;
    };
    let Some(source) = config.file_source().downcast_ref::<ParquetSource>() else {
        return plan;
    };
    let Some(inner) = source.parquet_file_reader_factory() else {
        return plan;
    };
    let inner = Arc::clone(inner);
    let factory = PrefetchReaderFactory::new(inner, store, options);
    let source = source
        .clone()
        .with_parquet_file_reader_factory(Arc::new(factory));
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source))
        .build();
    DataSourceExec::from_data_source(config)
}

/// A partition's byte range of a file, in the unsigned form of the readers.
pub fn byte_range(range: Option<&FileRange>) -> Option<Range<u64>> {
    let range = range?;
    let start = u64::try_from(range.start).ok()?;
    let end = u64::try_from(range.end).ok()?;
    Some(start..end)
}

/// The row groups whose first page starts in `range`, the rule DataFusion
/// uses to give each row group to one partition.
fn row_groups_in_range(row_groups: &[RowGroupMetaData], range: Option<&Range<u64>>) -> Vec<usize> {
    let mut order = Vec::with_capacity(row_groups.len());
    for (index, row_group) in row_groups.iter().enumerate() {
        let keep = match (range, row_group.columns().first()) {
            (Some(range), Some(column)) => {
                let offset = column
                    .dictionary_page_offset()
                    .unwrap_or(column.data_page_offset());
                match u64::try_from(offset) {
                    Ok(offset) => range.contains(&offset),
                    Err(_) => false,
                }
            }
            _ => true,
        };
        if keep {
            order.push(index);
        }
    }
    order
}

/// Drop the spans before `position`, and size the window from their use.
///
/// Without the exact row groups of the scan, the window starts at one row
/// group. It doubles for each row group read ahead that the scan used, and
/// drops back to one when the scan skipped one, so a scan that prunes row
/// groups reads little it does not use.
fn settle(state: &mut State, position: usize, most: usize) {
    if !state.exact {
        for (at, spans) in state.spans.range(..position) {
            if spans.is_empty() {
                continue;
            }
            if state.used.contains(at) {
                state.window = (state.window * 2).min(most);
            } else {
                state.window = 1;
            }
        }
    }
    evict_before(&mut state.spans, position);
    state.used = state.used.split_off(&position);
}

/// Abort and drop the spans of the row groups before `position`.
fn evict_before(spans: &mut BTreeMap<usize, Vec<Span>>, position: usize) {
    let kept = spans.split_off(&position);
    for old in spans.values() {
        for span in old {
            span.abort.abort();
        }
    }
    *spans = kept;
}

/// What a span fetch needs.
struct SpanFetch<'a> {
    store: &'a Arc<dyn ObjectStore>,
    location: &'a Path,
    runtime: &'a tokio::runtime::Handle,
    options: &'a PrefetchOptions,
}

/// The row groups the reader sees before it judges how often the filter keeps rows.
const FOLLOW_SAMPLE: usize = 4;

/// How far the reader reads ahead the columns after a filter while it samples.
const SAMPLE_AHEAD: usize = 2;

/// Learn the lead columns from the first request at a row group, and count the
/// row groups where a later request read other columns.
fn learn_lead_columns(state: &mut State, position: usize, requested: &[usize]) {
    let first = state.last != Some(position);
    if first {
        state.visits += 1;
        state.followed = false;
    }
    for column in requested {
        if first {
            state.lead[*column] = true;
        } else if !state.lead[*column] && !state.followed {
            state.follows += 1;
            state.followed = true;
        }
    }
}

/// Request the learned columns of the row groups at `position` and after,
/// within the read-ahead limits.
fn read_ahead(state: &mut State, position: usize, fetch: &SpanFetch<'_>) {
    // With the lead column rule, read ahead the columns after the filter while
    // the filter keeps rows in most row groups. A short scan must not wait for
    // each fetch, so assume it does at first, but only a few row groups ahead.
    let sampling = fetch.options.lead_columns && state.visits < FOLLOW_SAMPLE;
    let follow_ahead = !fetch.options.lead_columns || sampling || state.follows * 2 >= state.visits;
    let last = position
        .saturating_add(state.window)
        .min(state.order.len().saturating_sub(1));
    let mut ahead_bytes = 0;
    for (at, spans) in state.spans.range(position + 1..) {
        if *at <= last {
            for span in spans {
                ahead_bytes += span.range.end - span.range.start;
            }
        }
    }
    for at in position..=last {
        let Some(&row_group) = state.order.get(at) else {
            break;
        };
        let chunks = &state.layout.chunks[row_group];
        let follow = follow_ahead && (!sampling || at <= position + SAMPLE_AHEAD);
        let spans = state.spans.entry(at).or_default();
        let mut missing = Vec::new();
        for (column, wanted) in state.columns.iter().enumerate() {
            if *wanted
                && (state.lead[column] || follow)
                && !state.sparse[column]
                && column < chunks.len()
                && !covers(spans, column)
            {
                missing.push((chunks[column].clone(), column));
            }
        }
        // The row group that decodes gets only what the scan requested of it.
        if at == position {
            continue;
        }
        for (range, columns) in coalesce(missing, fetch.options.coalesce) {
            let length = range.end - range.start;
            if ahead_bytes + length > fetch.options.bytes {
                return;
            }
            ahead_bytes += length;
            spans.push(spawn_span(range, columns, fetch));
        }
    }
}

fn covers(spans: &[Span], column: usize) -> bool {
    for span in spans {
        if span.columns.contains(&column) {
            return true;
        }
    }
    false
}

/// Merge the column chunks with a gap of at most `gap` bytes into one range each.
fn coalesce(mut chunks: Vec<(Range<u64>, usize)>, gap: u64) -> Vec<(Range<u64>, Vec<usize>)> {
    chunks.sort_unstable_by_key(chunk_start);
    let mut merged: Vec<(Range<u64>, Vec<usize>)> = Vec::new();
    for (range, column) in chunks {
        if let Some((last, columns)) = merged.last_mut()
            && range.start <= last.end.saturating_add(gap)
        {
            last.end = last.end.max(range.end);
            columns.push(column);
            continue;
        }
        merged.push((range, vec![column]));
    }
    merged
}

fn chunk_start(chunk: &(Range<u64>, usize)) -> u64 {
    chunk.0.start
}

fn spawn_span(range: Range<u64>, columns: Vec<usize>, fetch: &SpanFetch<'_>) -> Span {
    let handle = fetch.runtime.spawn(fetch_range(
        Arc::clone(fetch.store),
        fetch.location.clone(),
        range.clone(),
    ));
    let abort = handle.abort_handle();
    Span {
        range,
        columns,
        bytes: join_span(handle).boxed().shared(),
        abort,
    }
}

async fn fetch_range(store: Arc<dyn ObjectStore>, location: Path, range: Range<u64>) -> SpanResult {
    match store.get_range(&location, range).await {
        Ok(bytes) => Ok(bytes),
        Err(e) => Err(e.to_string()),
    }
}

async fn join_span(handle: JoinHandle<SpanResult>) -> SpanResult {
    match handle.await {
        Ok(result) => result,
        Err(e) => Err(format!("prefetch task failed: {e}")),
    }
}

/// The span that holds all of `range`, the offset of its first byte, and its position.
fn find_span(
    state: &State,
    range: &Range<u64>,
) -> Option<(Shared<BoxFuture<'static, SpanResult>>, u64, usize)> {
    let (row_group, _) = state.layout.locate(range)?;
    let position = state.position[row_group]?;
    for span in state.spans.get(&position)? {
        if span.range.start <= range.start && range.end <= span.range.end {
            return Some((span.bytes.clone(), span.range.start, position));
        }
    }
    None
}

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow::array::{Int64Array, RecordBatch, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::arrow::ParquetRecordBatchStreamBuilder;
    use datafusion::parquet::arrow::ProjectionMask;
    use datafusion::parquet::arrow::arrow_reader::{
        ArrowPredicateFn, ArrowReaderMetadata, RowFilter,
    };
    use datafusion::parquet::arrow::async_reader::ParquetObjectReader;
    use datafusion::parquet::file::properties::WriterProperties;
    use futures::TryStreamExt;
    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
        PutMultipartOptions, PutOptions, PutPayload, PutResult,
    };

    /// A store that records the byte ranges it serves.
    #[derive(Debug)]
    struct RecordingStore {
        inner: InMemory,
        ranges: Mutex<Vec<Range<u64>>>,
        in_flight: AtomicUsize,
        most_in_flight: AtomicUsize,
    }

    impl RecordingStore {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: InMemory::new(),
                ranges: Mutex::new(Vec::new()),
                in_flight: AtomicUsize::new(0),
                most_in_flight: AtomicUsize::new(0),
            })
        }

        fn reset(&self) {
            self.ranges.lock().unwrap().clear();
            self.most_in_flight.store(0, Ordering::SeqCst);
        }
    }

    impl fmt::Display for RecordingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "RecordingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for RecordingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(
            &self,
            location: &Path,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if let Some(object_store::GetRange::Bounded(range)) = &options.range {
                self.ranges.lock().unwrap().push(range.clone());
            }
            // A short delay stands in for a round trip, so reads that run at the same time overlap.
            let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.most_in_flight.fetch_max(now, Ordering::SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            self.inner.get_opts(location, options).await
        }

        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<Path>>,
        ) -> BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    const ROWS: i64 = 4000;
    const GROUP_ROWS: usize = 500;

    async fn write_file(store: &RecordingStore, location: &Path) -> u64 {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let mut ids = Vec::new();
        let mut names = Vec::new();
        let mut values = Vec::new();
        for i in 0..ROWS {
            ids.push(i);
            names.push(format!("name-{i}"));
            values.push(i * 3);
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(names)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap();
        // Small plain pages, so a selective filter can skip pages.
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(GROUP_ROWS))
            .set_data_page_row_count_limit(50)
            .set_write_batch_size(50)
            .set_dictionary_enabled(false)
            .build();
        let mut buffer = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buffer, schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let size = buffer.len() as u64;
        store.inner.put(location, buffer.into()).await.unwrap();
        size
    }

    fn reader_with(
        store: &Arc<RecordingStore>,
        location: &Path,
        size: u64,
        options: PrefetchOptions,
    ) -> PrefetchReader {
        let dyn_store: Arc<dyn ObjectStore> = Arc::clone(store) as Arc<dyn ObjectStore>;
        let inner =
            ParquetObjectReader::new(Arc::clone(&dyn_store), location.clone()).with_file_size(size);
        PrefetchReader::new(Box::new(inner), dyn_store, location.clone(), None, options)
    }

    fn reader(store: &Arc<RecordingStore>, location: &Path, size: u64) -> PrefetchReader {
        reader_with(store, location, size, PrefetchOptions::REMOTE)
    }

    /// The decoded footer of the file, read with a plain reader.
    async fn footer(
        store: &Arc<RecordingStore>,
        location: &Path,
        size: u64,
    ) -> Arc<ParquetMetaData> {
        let probe = ParquetRecordBatchStreamBuilder::new(reader(store, location, size))
            .await
            .unwrap();
        Arc::clone(probe.metadata())
    }

    fn arrow_metadata(metadata: Arc<ParquetMetaData>) -> ArrowReaderMetadata {
        ArrowReaderMetadata::try_new(metadata, ArrowReaderOptions::new()).unwrap()
    }

    fn value_is_even(
        batch: RecordBatch,
    ) -> Result<arrow::array::BooleanArray, arrow::error::ArrowError> {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut out = Vec::with_capacity(values.len());
        for value in values.iter() {
            out.push(value.map(is_even));
        }
        Ok(arrow::array::BooleanArray::from(out))
    }

    fn is_even(value: i64) -> bool {
        value % 2 == 0
    }

    fn ids_of(batches: &[RecordBatch]) -> Vec<i64> {
        let mut ids = Vec::new();
        for batch in batches {
            let column = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for value in column.values() {
                ids.push(*value);
            }
        }
        ids
    }

    /// The row group whose bytes hold all of `range`, or `None` for a range outside the data.
    fn row_group_of(layout: &Layout, range: &Range<u64>) -> Option<usize> {
        let mut row_group = None;
        for (start, end, index) in &layout.row_groups {
            if *start <= range.start && range.end <= *end {
                row_group = Some(*index);
            }
        }
        row_group
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_filtered_scan_reads_the_same_rows_with_reads_in_parallel() {
        let store = RecordingStore::new();
        let location = Path::from("data.parquet");
        let size = write_file(&store, &location).await;

        let mut results = Vec::new();
        let mut in_flight = Vec::new();
        for prefetch in [false, true] {
            store.reset();
            let plain = ParquetObjectReader::new(
                Arc::clone(&store) as Arc<dyn ObjectStore>,
                location.clone(),
            )
            .with_file_size(size);
            let boxed: Box<dyn AsyncFileReader> = if prefetch {
                Box::new(reader(&store, &location, size))
            } else {
                Box::new(plain)
            };
            let builder = ParquetRecordBatchStreamBuilder::new(boxed).await.unwrap();
            let filter_mask = ProjectionMask::roots(builder.parquet_schema(), [2]);
            let filter = ArrowPredicateFn::new(filter_mask, value_is_even);
            let projection = ProjectionMask::roots(builder.parquet_schema(), [0, 1]);
            let stream = builder
                .with_projection(projection)
                .with_row_filter(RowFilter::new(vec![Box::new(filter)]))
                .build()
                .unwrap();
            let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
            results.push(ids_of(&batches));
            in_flight.push(store.most_in_flight.load(Ordering::SeqCst));
        }
        assert_eq!(results[0], results[1]);
        assert_eq!(results[0].len(), ROWS as usize / 2);
        assert_eq!(in_flight[0], 1, "a plain scan reads one range at a time");
        assert!(
            in_flight[1] > 1,
            "prefetch had {} reads in flight",
            in_flight[1]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_exact_plan_reads_ahead_only_its_row_groups() {
        let store = RecordingStore::new();
        let location = Path::from("data.parquet");
        let size = write_file(&store, &location).await;
        let metadata = footer(&store, &location, size).await;
        let layout = Layout::new(&metadata);
        store.reset();

        let plan = PrefetchPlan::new();
        plan.set(vec![1, 5]);
        let prefetch = reader(&store, &location, size)
            .with_metadata(Arc::clone(&metadata))
            .with_plan(plan);
        let stream =
            ParquetRecordBatchStreamBuilder::new_with_metadata(prefetch, arrow_metadata(metadata))
                .with_row_groups(vec![1, 5])
                .build()
                .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        let ids = ids_of(&batches);
        assert_eq!(ids.len(), 2 * GROUP_ROWS);
        assert_eq!(ids[0], GROUP_ROWS as i64);
        assert_eq!(ids[GROUP_ROWS], 5 * GROUP_ROWS as i64);

        for range in store.ranges.lock().unwrap().iter() {
            let row_group = row_group_of(&layout, range);
            assert!(
                row_group == Some(1) || row_group == Some(5),
                "read {range:?} of row group {row_group:?}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_given_no_footer_asks_the_inner_reader() {
        let store = RecordingStore::new();
        let location = Path::from("data.parquet");
        let size = write_file(&store, &location).await;
        let metadata = footer(&store, &location, size).await;
        store.reset();

        // The builder gets the footer, so the reader sees no `get_metadata` call.
        let stream = ParquetRecordBatchStreamBuilder::new_with_metadata(
            reader(&store, &location, size),
            arrow_metadata(metadata),
        )
        .build()
        .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(ids_of(&batches).len(), ROWS as usize);
        let in_flight = store.most_in_flight.load(Ordering::SeqCst);
        assert!(in_flight > 1, "{in_flight} reads in flight");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_scan_that_skips_row_groups_reads_nothing_ahead() {
        let store = RecordingStore::new();
        let location = Path::from("data.parquet");
        let size = write_file(&store, &location).await;
        let metadata = footer(&store, &location, size).await;
        let layout = Layout::new(&metadata);
        store.reset();

        // No plan: the reader sees the row groups only as the scan requests them.
        let stream = ParquetRecordBatchStreamBuilder::new_with_metadata(
            reader(&store, &location, size),
            arrow_metadata(metadata),
        )
        .with_row_groups(vec![1, 3, 5])
        .build()
        .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(ids_of(&batches).len(), 3 * GROUP_ROWS);

        // The footer is in no row group.
        for range in store.ranges.lock().unwrap().iter() {
            let row_group = row_group_of(&layout, range);
            assert!(
                matches!(row_group, None | Some(1 | 3 | 5)),
                "read {range:?} of row group {row_group:?}"
            );
        }
    }

    fn id_in_first_tenth(
        batch: RecordBatch,
    ) -> Result<arrow::array::BooleanArray, arrow::error::ArrowError> {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut out = Vec::with_capacity(ids.len());
        for id in ids.values() {
            out.push(*id % (GROUP_ROWS as i64) < GROUP_ROWS as i64 / 10);
        }
        Ok(arrow::array::BooleanArray::from(out))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_column_read_by_page_is_not_read_ahead() {
        let store = RecordingStore::new();
        let location = Path::from("data.parquet");
        let size = write_file(&store, &location).await;

        let options = ArrowReaderOptions::new().with_page_index(true);
        let builder = ParquetRecordBatchStreamBuilder::new_with_options(
            reader(&store, &location, size),
            options,
        )
        .await
        .unwrap();
        let layout = Layout::new(builder.metadata());
        store.reset();
        let filter_mask = ProjectionMask::roots(builder.parquet_schema(), [0]);
        let filter = ArrowPredicateFn::new(filter_mask, id_in_first_tenth);
        let projection = ProjectionMask::roots(builder.parquet_schema(), [0, 1]);
        let stream = builder
            .with_projection(projection)
            .with_row_filter(RowFilter::new(vec![Box::new(filter)]))
            .build()
            .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(ids_of(&batches).len(), ROWS as usize / 10);

        // The bytes read of the `name` column, against the size of its chunks.
        let mut name_chunks = 0;
        let mut name_read = 0;
        for row_group in &layout.chunks {
            name_chunks += row_group[1].end - row_group[1].start;
        }
        for range in store.ranges.lock().unwrap().iter() {
            for row_group in &layout.chunks {
                let chunk = &row_group[1];
                let start = range.start.max(chunk.start);
                let end = range.end.min(chunk.end);
                name_read += end.saturating_sub(start);
            }
        }
        assert!(
            name_read * 2 < name_chunks,
            "read {name_read} of {name_chunks} name bytes"
        );
    }

    fn id_in_first_group(
        batch: RecordBatch,
    ) -> Result<arrow::array::BooleanArray, arrow::error::ArrowError> {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut out = Vec::with_capacity(ids.len());
        for id in ids.values() {
            out.push(*id < GROUP_ROWS as i64);
        }
        Ok(arrow::array::BooleanArray::from(out))
    }

    /// The ranges a scan of every row group reads, with a filter that keeps
    /// rows of the first row group only.
    async fn ranges_of_a_scan_with_one_match(lead_columns: bool) -> (Layout, Vec<Range<u64>>) {
        let store = RecordingStore::new();
        let location = Path::from("data.parquet");
        let size = write_file(&store, &location).await;
        let metadata = footer(&store, &location, size).await;
        let layout = Layout::new(&metadata);
        store.reset();

        let plan = PrefetchPlan::new();
        plan.set((0..metadata.num_row_groups()).collect());
        let options = PrefetchOptions {
            row_groups: 1,
            ..PrefetchOptions::REMOTE
        }
        .with_lead_columns(lead_columns);
        let prefetch = reader_with(&store, &location, size, options)
            .with_metadata(Arc::clone(&metadata))
            .with_plan(plan);
        let builder =
            ParquetRecordBatchStreamBuilder::new_with_metadata(prefetch, arrow_metadata(metadata));
        let filter_mask = ProjectionMask::roots(builder.parquet_schema(), [0]);
        let filter = ArrowPredicateFn::new(filter_mask, id_in_first_group);
        let projection = ProjectionMask::roots(builder.parquet_schema(), [0, 1]);
        let stream = builder
            .with_projection(projection)
            .with_row_filter(RowFilter::new(vec![Box::new(filter)]))
            .build()
            .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(ids_of(&batches).len(), GROUP_ROWS);
        let ranges = store.ranges.lock().unwrap().clone();
        (layout, ranges)
    }

    /// The row groups from `FOLLOW_SAMPLE` on of which a range read part of `name`.
    fn name_reads_after_the_sample(layout: &Layout, ranges: &[Range<u64>]) -> Vec<usize> {
        let mut read = Vec::new();
        for range in ranges {
            for (row_group, chunks) in layout.chunks.iter().enumerate().skip(FOLLOW_SAMPLE) {
                let chunk = &chunks[1];
                if range.start < chunk.end && chunk.start < range.end {
                    read.push(row_group);
                }
            }
        }
        read
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn output_columns_of_row_groups_with_no_match_are_not_read() {
        let (layout, ranges) = ranges_of_a_scan_with_one_match(true).await;
        // The reader reads `name` ahead while it samples the first row groups. Once
        // it sees that the filter keeps rows in few of them, it stops.
        let read = name_reads_after_the_sample(&layout, &ranges);
        assert!(read.is_empty(), "read `name` of row groups {read:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn without_the_lead_column_rule_output_columns_are_read_ahead() {
        let (layout, ranges) = ranges_of_a_scan_with_one_match(false).await;
        let read = name_reads_after_the_sample(&layout, &ranges);
        assert!(!read.is_empty(), "read no `name` ahead after the sample");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_past_the_data_before_the_plan_leave_the_plan_exact() {
        let store = RecordingStore::new();
        let location = Path::from("data.parquet");
        let size = write_file(&store, &location).await;
        let metadata = footer(&store, &location, size).await;
        let layout = Layout::new(&metadata);
        let end = data_end(&metadata);
        store.reset();

        // A bloom filter read comes after the data and before the caller sets the plan.
        let plan = PrefetchPlan::new();
        let mut prefetch = reader(&store, &location, size)
            .with_metadata(Arc::clone(&metadata))
            .with_plan(plan.clone());
        prefetch.get_bytes(end..end + 8).await.unwrap();
        assert!(
            prefetch.state.is_none(),
            "a read past the data fixed the state"
        );
        plan.set(vec![2, 6]);
        let stream =
            ParquetRecordBatchStreamBuilder::new_with_metadata(prefetch, arrow_metadata(metadata))
                .with_row_groups(vec![2, 6])
                .build()
                .unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(ids_of(&batches).len(), 2 * GROUP_ROWS);
        for range in store.ranges.lock().unwrap().iter() {
            let row_group = row_group_of(&layout, range);
            assert!(
                matches!(row_group, None | Some(2 | 6)),
                "read {range:?} of row group {row_group:?}"
            );
        }
    }

    #[test]
    fn coalesce_merges_close_chunks() {
        let merged = coalesce(vec![(20..30, 2), (0..10, 0), (100..110, 3), (12..18, 1)], 5);
        assert_eq!(merged, vec![(0..30, vec![0, 1, 2]), (100..110, vec![3])]);
    }

    #[test]
    fn the_remote_options_use_the_lead_column_rule() {
        let expected = PrefetchOptions {
            row_groups: 8,
            bytes: 64 * 1024 * 1024,
            coalesce: 64 * 1024,
            lead_columns: true,
        };
        assert_eq!(PrefetchOptions::REMOTE, expected);
        let all_columns = PrefetchOptions {
            lead_columns: false,
            ..expected
        };
        assert_eq!(
            PrefetchOptions::REMOTE.with_lead_columns(false),
            all_columns
        );
    }
}
