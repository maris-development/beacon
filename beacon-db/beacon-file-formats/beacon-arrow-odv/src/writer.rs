use std::{
    fs::File,
    io::{Read, Seek, Write},
    path::Path,
    sync::Arc,
};

use arrow::{
    array::{Array, ArrayRef, AsArray, RecordBatch, Scalar, StringArray, StringBuilder},
    datatypes::{DataType, Field, Schema, SchemaRef},
};
use async_zip::{base::write::ZipFileWriter, ZipEntryBuilder};
use futures::{AsyncSeekExt, AsyncWrite, AsyncWriteExt};
use serde::{Deserialize, Serialize};
use tokio_util::compat::TokioAsyncReadCompatExt;
use utoipa::ToSchema;
use walkdir::WalkDir;
use zip::write::FileOptions;
/// Information about a column in ODV format
///
/// This struct contains metadata about how a data column should be formatted and written in ODV output,
/// including its label, comments, precision, quality flags, and units.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ColumnInfo {
    /// The name/label of the column
    pub column_name: String,
    /// Optional descriptive comment about the column's contents
    pub comment: Option<String>,
    /// Number of significant digits to use when writing numeric values
    pub significant_digits: Option<u32>,
    /// Name of an optional quality flag column associated with this data column
    pub qf_column: Option<String>,
    /// Physical units of the column values (e.g. "degrees_C", "PSU")
    #[serde(alias = "unit")]
    pub units: Option<String>,
}

/// Configuration options for ODV output
///
/// This struct contains all the configuration needed to properly format data for ODV output,
/// including column specifications and mappings.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OdvOptions {
    /// Specification for the longitude column
    pub longitude_column: ColumnInfo,
    /// Specification for the latitude column
    pub latitude_column: ColumnInfo,
    /// Specification for the depth/pressure column
    pub depth_column: ColumnInfo,
    /// Name of the column containing timestamp data
    pub time_column: ColumnInfo,
    /// Name of the column containing cruise/deployment identifiers
    pub key_column: String,
    /// Quality flag schema identifier
    pub qf_schema: String,
    /// Specifications for data value columns
    pub data_columns: Vec<ColumnInfo>,
    /// Specifications for metadata columns
    #[serde(alias = "metadata_columns")]
    pub meta_columns: Vec<ColumnInfo>,
    #[serde(default)]
    pub archiving: ArchivingMethod,
    #[serde(default)]
    pub feature_type_column: Option<String>,
    #[serde(default)]
    pub compression: CompressionType,
}

#[derive(Default, Clone, Debug, Serialize, Deserialize, ToSchema)]
pub enum CompressionType {
    Stored,
    #[default]
    Deflate,
    Zstd,
}

#[derive(Default, Debug, Clone, Serialize, Deserialize, ToSchema)]
pub enum ArchivingMethod {
    #[default]
    ZipStd,
    #[serde(rename = "zip_deflate")]
    ZipDeflate,
}

impl ArchivingMethod {
    fn impl_archive_directory<T>(
        src_dir: &Path,
        writer: T,
        method: zip::CompressionMethod,
    ) -> zip::result::ZipResult<()>
    where
        T: Write + Seek,
    {
        let mut zip = zip::ZipWriter::new(writer);
        let options: FileOptions<'_, ()> = FileOptions::default()
            .compression_method(method)
            .large_file(true);

        let src_dir = src_dir.canonicalize()?;
        let mut buffer = Vec::new();

        for entry in WalkDir::new(&src_dir) {
            let entry = entry.unwrap();
            let path = entry.path();
            let name = path.strip_prefix(&src_dir).unwrap();

            if path.is_file() {
                // Start a new file entry in the archive
                zip.start_file(name.to_str().unwrap(), options)?;
                let mut f = File::open(path)?;
                f.read_to_end(&mut buffer)?;
                zip.write_all(&buffer)?;
                buffer.clear();
            }
        }
        zip.finish()?;
        Ok(())
    }

    pub fn archive_directory<T>(&self, src_dir: &Path, writer: T) -> zip::result::ZipResult<()>
    where
        T: Write + Seek,
    {
        match self {
            Self::ZipStd => {
                Self::impl_archive_directory(src_dir, writer, zip::CompressionMethod::Stored)
            }
            Self::ZipDeflate => {
                Self::impl_archive_directory(src_dir, writer, zip::CompressionMethod::Deflated)
            }
        }
    }
}

impl OdvOptions {
    pub fn try_from_arrow_schema(schema: SchemaRef) -> anyhow::Result<Self> {
        let mut options = Self::default();

        let columns: indexmap::IndexMap<String, Arc<Field>> = schema
            .fields()
            .iter()
            .map(|field| (field.name().to_lowercase(), field.clone()))
            .collect();

        for (column, field) in &columns {
            if !column.ends_with("_qc") && !column.ends_with("_qf") {
                if column != &options.depth_column.column_name.to_lowercase()
                    && column != &options.time_column.column_name.to_lowercase()
                    && column != &options.latitude_column.column_name.to_lowercase()
                    && column != &options.longitude_column.column_name.to_lowercase()
                    && column != &options.key_column.to_lowercase()
                {
                    // Assume its a metadata column
                    let mut column_info = ColumnInfo {
                        column_name: field.name().clone(),
                        comment: None,
                        significant_digits: None,
                        qf_column: None,
                        units: None,
                    };

                    //Check if we can find a quality flag column for this data column
                    let expected_qf_col_names =
                        vec![format!("{}_qf", column), format!("{}_qc", column)];

                    for qf_col_name in expected_qf_col_names {
                        if let Some(qf_field) = columns.get(&qf_col_name) {
                            column_info.qf_column = Some(qf_field.name().to_string());
                            break;
                        }
                    }

                    if column_info.qf_column.is_some() {
                        options.data_columns.push(column_info);
                    } else {
                        options.meta_columns.push(column_info);
                    }
                }
            }
        }

        Ok(options)
    }

    /// Sets the longitude column specification
    ///
    /// # Arguments
    /// * `column` - Column info for longitude values
    pub fn with_longitude_column(mut self, column: ColumnInfo) -> Self {
        self.longitude_column = column;
        self
    }

    /// Sets the latitude column specification
    ///
    /// # Arguments
    /// * `column` - Column info for latitude values
    pub fn with_latitude_column(mut self, column: ColumnInfo) -> Self {
        self.latitude_column = column;
        self
    }

    /// Sets the depth column specification
    ///
    /// # Arguments
    /// * `column` - Column info for depth/pressure values
    pub fn with_depth_column(mut self, column: ColumnInfo) -> Self {
        self.depth_column = column;
        self
    }

    /// Sets the time column name
    ///
    /// # Arguments
    /// * `column` - Name of column containing timestamps
    pub fn with_time_column(mut self, column: ColumnInfo) -> Self {
        self.time_column = column;
        self
    }

    /// Sets the key column name
    ///
    /// # Arguments
    /// * `column` - Name of column containing cruise/deployment IDs
    pub fn with_key_column(mut self, column: String) -> Self {
        self.key_column = column;
        self
    }

    /// Sets the quality flag schema
    ///
    /// # Arguments
    /// * `schema` - Quality flag schema identifier
    pub fn with_qf_schema(mut self, schema: String) -> Self {
        self.qf_schema = schema;
        self
    }
}

impl Default for OdvOptions {
    fn default() -> Self {
        Self {
            time_column: ColumnInfo {
                column_name: "yyyy-MM-ddTHH:mm:ss.SSS".to_string(),
                comment: None,
                significant_digits: None,
                qf_column: None,
                units: None,
            },
            key_column: "Cruise".to_string(),
            qf_schema: "SEADATANET".to_string(),
            depth_column: ColumnInfo {
                column_name: "Depth [m]".to_string(),
                comment: None,
                significant_digits: None,
                qf_column: None,
                units: None,
            },
            latitude_column: ColumnInfo {
                column_name: "Latitude [degrees north]".to_string(),
                comment: None,
                significant_digits: None,
                qf_column: None,
                units: None,
            },
            longitude_column: ColumnInfo {
                column_name: "Longitude [degrees east]".to_string(),
                comment: None,
                significant_digits: None,
                qf_column: None,
                units: None,
            },
            data_columns: vec![],
            meta_columns: vec![],
            archiving: ArchivingMethod::default(),
            feature_type_column: None,
            compression: CompressionType::default(),
        }
    }
}

/// Asynchronous writer for ODV formatted data files
///
/// This struct handles writing data in ODV format, automatically classifying data into different ODV types
/// (profiles, time series, trajectories) and writing to appropriate output files.
pub struct AsyncOdvWriter<W: AsyncWrite + Unpin + Send> {
    /// Configuration options for ODV output
    options: OdvOptions,
    /// The input schema with every string column as `Utf8`.
    input_schema: SchemaRef,
    /// Compression settings for ODV output
    compression: async_zip::Compression,
    /// File for writing records that cannot be clearly classified
    error_file: OdvFile<Error, File>,
    /// File for writing time series data
    timeseries_file: OdvFile<TimeSeries, File>,
    /// File for writing profile data
    profile_file: OdvFile<Profiles, File>,
    /// File for writing trajectory data
    trajectory_file: OdvFile<Trajectories, File>,

    zip_file_writer: ZipFileWriter<W>,

    /// Key entry cache
    trajectory_profile_key_entry_state: Option<FileWriterState>,
    trajectory_time_series_key_entry_state: Option<FileWriterState>,

    /// The last key run of the previous input batch, not yet classified.
    pending_key_batch: Option<RecordBatch>,
}

struct FileWriterState {
    entry_key: Scalar<ArrayRef>,
    key_state: KeyEntryState,
}

impl FileWriterState {
    fn is_equal_entry_key(&self, other_key: &Scalar<ArrayRef>) -> bool {
        let eq_array = arrow::compute::kernels::cmp::eq(&self.entry_key, other_key).unwrap();
        eq_array
            .as_any()
            .downcast_ref::<arrow::array::BooleanArray>()
            .unwrap()
            .value(0)
    }

    fn is_equal_key_state(&self, other_state: &KeyEntryState) -> bool {
        self.key_state == *other_state
    }
}

#[derive(Default, Clone, Debug)]
struct KeyEntryState {
    key: Vec<Scalar<ArrayRef>>,
    count: usize,
}

impl KeyEntryState {
    fn new(key: Vec<Scalar<ArrayRef>>) -> Self {
        Self { key, count: 0 }
    }
}

impl PartialEq for KeyEntryState {
    fn eq(&self, other: &Self) -> bool {
        if self.key.len() != other.key.len() {
            return false;
        }

        for (a, b) in self.key.iter().zip(other.key.iter()) {
            let eq_array = arrow::compute::kernels::cmp::eq(a, b).unwrap();
            if !eq_array
                .as_any()
                .downcast_ref::<arrow::array::BooleanArray>()
                .unwrap()
                .value(0)
            {
                return false;
            }
        }

        true
    }
}

impl<W: AsyncWrite + Unpin + Send> AsyncOdvWriter<W> {
    pub async fn new_from_dyn(
        writer: W,
        input_schema: SchemaRef,
        options: OdvOptions,
    ) -> anyhow::Result<Self> {
        let zip_file_writer = ZipFileWriter::new(writer);
        let input_schema = Self::utf8_schema(&input_schema, &options.key_column);

        let error_file =
            OdvFile::<Error, File>::new(tempfile::tempfile()?, &options, input_schema.clone())?;

        let timeseries_file = OdvFile::<TimeSeries, File>::new(
            tempfile::tempfile()?,
            &options,
            input_schema.clone(),
        )?;

        let profile_file =
            OdvFile::<Profiles, File>::new(tempfile::tempfile()?, &options, input_schema.clone())?;

        let trajectory_file = OdvFile::<Trajectories, File>::new(
            tempfile::tempfile()?,
            &options,
            input_schema.clone(),
        )?;

        let compression = match options.compression {
            CompressionType::Stored => async_zip::Compression::Stored,
            CompressionType::Deflate => async_zip::Compression::Deflate,
            CompressionType::Zstd => async_zip::Compression::Zstd,
        };

        Ok(Self {
            options,
            input_schema,
            error_file,
            timeseries_file,
            profile_file,
            trajectory_file,
            zip_file_writer,
            compression,
            trajectory_profile_key_entry_state: None,
            trajectory_time_series_key_entry_state: None,
            pending_key_batch: None,
        })
    }

    /// `schema` with each `LargeUtf8`, `Utf8View` and string dictionary column as `Utf8`,
    /// the one string type the ODV files write. The key column is always `Utf8`:
    /// the profile split appends a suffix to its values.
    fn utf8_schema(schema: &SchemaRef, key_column: &str) -> SchemaRef {
        let fields = schema
            .fields()
            .iter()
            .map(|field| {
                let is_string = field.name() == key_column
                    || match field.data_type() {
                        DataType::LargeUtf8 | DataType::Utf8View => true,
                        DataType::Dictionary(_, values) => matches!(
                            values.as_ref(),
                            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                        ),
                        _ => false,
                    };
                if is_string {
                    field.as_ref().clone().with_data_type(DataType::Utf8)
                } else {
                    field.as_ref().clone()
                }
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    /// Casts each column of `batch` whose type differs from `schema`.
    fn cast_to_schema(batch: RecordBatch, schema: &SchemaRef) -> anyhow::Result<RecordBatch> {
        if batch.schema().fields() == schema.fields() {
            return Ok(batch);
        }
        let columns = batch
            .columns()
            .iter()
            .zip(schema.fields())
            .map(|(column, field)| arrow::compute::cast(column, field.data_type()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(RecordBatch::try_new(schema.clone(), columns)?)
    }

    /// Creates a compressed zip archive containing all ODV output files
    ///
    /// # Arguments
    /// * `file_name` - Base name for the archive file
    /// * `dir_path` - Directory where archive should be written
    ///
    /// # Returns
    /// Result containing path to created archive or error if archival fails
    pub async fn finish(mut self) -> anyhow::Result<W> {
        if let Some(pending) = self.pending_key_batch.take() {
            self.write_key_batch(pending)?;
        }

        // Process each odv into the zip file by copying over the bytes
        let mut profiles = tokio::fs::File::from_std(self.profile_file.finish()?).compat();
        let mut timeseries = tokio::fs::File::from_std(self.timeseries_file.finish()?).compat();
        let mut trajectories = tokio::fs::File::from_std(self.trajectory_file.finish()?).compat();
        let mut errors = tokio::fs::File::from_std(self.error_file.finish()?).compat();

        // Move back file pointers to start
        profiles.seek(std::io::SeekFrom::Start(0)).await?;
        timeseries.seek(std::io::SeekFrom::Start(0)).await?;
        trajectories.seek(std::io::SeekFrom::Start(0)).await?;
        errors.seek(std::io::SeekFrom::Start(0)).await?;

        let mut profile_writer = self
            .zip_file_writer
            .write_entry_stream(ZipEntryBuilder::new("profile.txt".into(), self.compression))
            .await?;
        futures::io::copy(profiles, &mut profile_writer).await?;
        profile_writer.close().await?;

        let mut timeseries_writer = self
            .zip_file_writer
            .write_entry_stream(ZipEntryBuilder::new(
                "timeseries.txt".into(),
                self.compression,
            ))
            .await?;
        futures::io::copy(timeseries, &mut timeseries_writer).await?;
        timeseries_writer.close().await?;

        let mut trajectories_writer = self
            .zip_file_writer
            .write_entry_stream(ZipEntryBuilder::new(
                "trajectories.txt".into(),
                self.compression,
            ))
            .await?;
        futures::io::copy(trajectories, &mut trajectories_writer).await?;
        trajectories_writer.close().await?;

        let mut errors_writer = self
            .zip_file_writer
            .write_entry_stream(ZipEntryBuilder::new("errors.txt".into(), self.compression))
            .await?;
        futures::io::copy(errors, &mut errors_writer).await?;
        errors_writer.close().await?;

        let mut inner_writer = self.zip_file_writer.close().await?;
        inner_writer.flush().await?;

        Ok(inner_writer)
    }

    /// Writes a record batch of data in ODV format
    ///
    /// This method:
    /// 1. Splits the batch by key values
    /// 2. Classifies each sub-batch into an ODV type
    /// 3. Writes to the appropriate output file
    ///
    /// # Arguments
    /// * `record_batch` - Arrow record batch containing data to write
    ///
    /// # Returns
    /// Result indicating success or error during writing
    pub async fn write(&mut self, record_batch: RecordBatch) -> anyhow::Result<()> {
        let record_batch = Self::cast_to_schema(record_batch, &self.input_schema)?;
        //Key batches
        let mut key_batches = Self::key_batches(record_batch, &self.options)?;
        if key_batches.is_empty() {
            return Ok(());
        }

        // A key run can continue in the next input batch: join it before classification.
        if let Some(pending) = self.pending_key_batch.take() {
            if Self::same_key(&pending, &key_batches[0], &self.options.key_column)? {
                let joined =
                    arrow::compute::concat_batches(&pending.schema(), [&pending, &key_batches[0]])?;
                key_batches[0] = joined;
            } else {
                key_batches.insert(0, pending);
            }
        }
        self.pending_key_batch = key_batches.pop();

        for batch in key_batches {
            self.write_key_batch(batch)?;
        }

        Ok(())
    }

    /// True when the first rows of `left` and `right` have the same key.
    fn same_key(left: &RecordBatch, right: &RecordBatch, key_column: &str) -> anyhow::Result<bool> {
        let (Some(left_key), Some(right_key)) = (
            left.column_by_name(key_column),
            right.column_by_name(key_column),
        ) else {
            anyhow::bail!("Key column '{}' not found in batch.", key_column);
        };
        let left_key = arrow::compute::cast(&left_key.slice(0, 1), &DataType::Utf8)?;
        let right_key = arrow::compute::cast(&right_key.slice(0, 1), &DataType::Utf8)?;
        let left_key = left_key.as_string::<i32>();
        let right_key = right_key.as_string::<i32>();
        if left_key.is_null(0) || right_key.is_null(0) {
            return Ok(left_key.is_null(0) && right_key.is_null(0));
        }
        Ok(left_key.value(0) == right_key.value(0))
    }

    /// Classifies one key run and writes it to the ODV file of its type.
    fn write_key_batch(&mut self, batch: RecordBatch) -> anyhow::Result<()> {
        let batch_type = Self::classify_batch(
            batch,
            &self.options,
            &mut self.trajectory_profile_key_entry_state,
            &mut self.trajectory_time_series_key_entry_state,
        )?;

        match batch_type {
            OdvBatchType::Ambiguous(batch) => {
                self.error_file.write_batch(batch)?;
            }
            OdvBatchType::TimeSeries(batch) => {
                self.timeseries_file.write_batch(batch)?;
            }
            OdvBatchType::Profile(batch) => {
                self.profile_file.write_batch(batch)?;
            }
            OdvBatchType::Trajectory(batch) => {
                self.trajectory_file.write_batch(batch)?;
            }
            OdvBatchType::TrajectoryProfile(batches) => {
                for batch in batches {
                    self.profile_file.write_batch(batch)?;
                }
            }
            OdvBatchType::TimeSeriesProfile(batches) => {
                for batch in batches {
                    self.profile_file.write_batch(batch)?;
                }
            }
        }

        Ok(())
    }

    /// Splits a record batch into sub-batches based on key column values
    ///
    /// # Arguments
    /// * `batch` - Record batch to split
    /// * `odv_options` - ODV configuration options
    ///
    /// # Returns
    /// Result containing vector of sub-batches or error if splitting fails
    fn key_batches(
        batch: RecordBatch,
        odv_options: &OdvOptions,
    ) -> anyhow::Result<Vec<RecordBatch>> {
        let mut batches = vec![];

        let key_array = batch
            .column_by_name(&odv_options.key_column)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Key column '{}' not found in batch.",
                    odv_options.key_column
                )
            })?;

        let casted_array = arrow::compute::cast(key_array, &DataType::Utf8).map_err(|e| {
            anyhow::anyhow!(
                "Failed to cast key column '{}' to UTF-8: {:?}",
                odv_options.key_column,
                e
            )
        })?;

        let ranges = arrow::compute::kernels::partition::partition(&[casted_array])
            .map_err(|e| {
                anyhow::anyhow!(
                    "Failed to partition key column '{}': {:?}",
                    odv_options.key_column,
                    e
                )
            })?
            .ranges();

        for range in ranges {
            let batch = batch.slice(range.start, range.end - range.start);
            batches.push(batch);
        }

        Ok(batches)
    }

    /// Classifies a record batch into an ODV data type
    ///
    /// Classification is based on which columns show variation:
    /// - Changing position + time = Trajectory
    /// - Fixed position + changing time = Time Series
    /// - Fixed position + time + changing depth = Profile
    ///
    /// # Arguments
    /// * `batch` - Record batch to classify
    /// * `odv_options` - ODV configuration options
    ///
    /// # Returns
    /// Result containing classified ODV batch type or error if classification fails
    fn classify_batch(
        batch: RecordBatch,
        odv_options: &OdvOptions,
        profile_file_state: &mut Option<FileWriterState>,
        time_series_file_state: &mut Option<FileWriterState>,
    ) -> anyhow::Result<OdvBatchType> {
        let lon_col = batch
            .column_by_name(&odv_options.longitude_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Longitude column '{}' not found in batch.",
                    odv_options.longitude_column.column_name
                )
            })?;
        let lat_col = batch
            .column_by_name(&odv_options.latitude_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Latitude column '{}' not found in batch.",
                    odv_options.latitude_column.column_name
                )
            })?;
        let time_col = batch
            .column_by_name(&odv_options.time_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Time column '{}' not found in batch.",
                    odv_options.time_column.column_name
                )
            })?;
        let depth_col = batch
            .column_by_name(&odv_options.depth_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Depth column '{}' not found in batch.",
                    odv_options.depth_column.column_name
                )
            })?;

        if let Some(feature_type_column) = &odv_options.feature_type_column {
            if let Some(feature_type) = Self::classify_batch_feature_type(
                batch.clone(),
                feature_type_column,
                &odv_options.longitude_column.column_name,
                &odv_options.latitude_column.column_name,
                &odv_options.time_column.column_name,
                &odv_options.key_column,
                profile_file_state,
                time_series_file_state,
            )? {
                return Ok(feature_type);
            }
        }

        let has_moving_position = Self::has_changes(lon_col) || Self::has_changes(lat_col);
        let has_changing_time = Self::has_changes(time_col);
        let has_changing_depth = Self::has_changes(depth_col);

        let mut types = vec![];

        if has_moving_position && has_changing_time && !has_changing_depth {
            types.push(OdvBatchType::Trajectory(batch.clone()));
        }
        if !has_moving_position && has_changing_time && !has_changing_depth {
            types.push(OdvBatchType::TimeSeries(batch.clone()));
        }
        if !has_moving_position && !has_changing_time && has_changing_depth {
            types.push(OdvBatchType::Profile(batch.clone()));
        }

        if types.len() > 1 || (has_moving_position && has_changing_time && has_changing_depth) {
            return Ok(OdvBatchType::Ambiguous(batch));
        }

        Ok(types.pop().unwrap_or(OdvBatchType::Profile(batch))) // Default to Profile
    }

    fn classify_batch_feature_type(
        batch: RecordBatch,
        feature_type_columns: &str,
        longitude_column: &str,
        latitude_column: &str,
        time_column_name: &str,
        key_column: &str,
        profile_file_state: &mut Option<FileWriterState>,
        time_series_file_state: &mut Option<FileWriterState>,
    ) -> anyhow::Result<Option<OdvBatchType>> {
        let feature_array = batch.column_by_name(feature_type_columns).ok_or_else(|| {
            anyhow::anyhow!(
                "Feature type column '{}' not found in batch.",
                feature_type_columns
            )
        })?;
        let feature_type_str_array = feature_array
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Feature type column '{}' is not a String.",
                    feature_type_columns
                )
            })?;

        if feature_type_str_array.is_null(0) {
            return Ok(None); // No feature type specified
        }

        let feature_type = feature_type_str_array.value(0);

        match feature_type {
            "profile" => Ok(Some(OdvBatchType::Profile(batch))),
            "timeSeries" => Ok(Some(OdvBatchType::TimeSeries(batch))),
            "trajectory" => Ok(Some(OdvBatchType::Trajectory(batch))),
            "trajectoryProfile" => {
                let longitude_column = batch
                    .column_by_name(longitude_column)
                    .expect("Longitude column not found")
                    .clone();
                let latitude_column = batch
                    .column_by_name(latitude_column)
                    .expect("Latitude column not found")
                    .clone();
                let time_column = batch
                    .column_by_name(time_column_name)
                    .expect("Time column not found")
                    .clone();

                // Partition the batch into trajectory profiles
                let partitions = arrow::compute::kernels::partition::partition(&[
                    longitude_column,
                    latitude_column,
                    time_column,
                ])
                .map_err(|e| {
                    anyhow::anyhow!("Failed to partition trajectory profile batch: {:?}", e)
                })?
                .ranges();

                let mut trajectory_profiles = vec![];
                for (i, range) in partitions.iter().enumerate() {
                    let profile = batch.slice(range.start, range.end - range.start);

                    // Map the key column of the profile record batch to the key_name[+i] format
                    let key_column_array = Self::key_strings(&profile, key_column)?;

                    let timestamp_scalar = Scalar::new(
                        profile
                            .column_by_name(time_column_name)
                            .unwrap()
                            .slice(0, 1),
                    );
                    let current_entry_key_state =
                        KeyEntryState::new(vec![timestamp_scalar.clone()]);
                    let entry_key_scalar =
                        Scalar::new(profile.column_by_name(key_column).unwrap().slice(0, 1));

                    if profile_file_state.is_none() {
                        *profile_file_state = Some(FileWriterState {
                            entry_key: entry_key_scalar.clone(),
                            key_state: current_entry_key_state.clone(),
                        });
                    }

                    let count = match profile_file_state.as_mut() {
                        Some(state) => {
                            if state.is_equal_entry_key(&entry_key_scalar) {
                                if state.is_equal_key_state(&current_entry_key_state) {
                                    state.key_state.count
                                } else {
                                    state.key_state.key = current_entry_key_state.key.clone();
                                    state.key_state.count += 1;
                                    state.key_state.count
                                }
                            } else {
                                state.entry_key = entry_key_scalar;
                                state.key_state =
                                    KeyEntryState::new(vec![timestamp_scalar.clone()]);
                                state.key_state.count
                            }
                        }
                        None => 0,
                    };

                    let updated_key_column = Arc::new(Self::append_suffix(
                        key_column_array,
                        &format!("[+{}]", count),
                    ));
                    // Update the record batch key column
                    let profile =
                        Self::replace_column(&profile, key_column, updated_key_column).unwrap();

                    trajectory_profiles.push(profile);
                }

                Ok(Some(OdvBatchType::TrajectoryProfile(trajectory_profiles)))
            }
            "timeSeriesProfile" => {
                let time_column = batch
                    .column_by_name(time_column_name)
                    .expect("Time column not found")
                    .clone();

                let partitions = arrow::compute::kernels::partition::partition(&[time_column])
                    .map_err(|e| {
                        anyhow::anyhow!("Failed to partition time series profile batch: {:?}", e)
                    })?
                    .ranges();

                let mut time_series_profiles = vec![];
                for (i, range) in partitions.iter().enumerate() {
                    let profile = batch.slice(range.start, range.end - range.start);

                    // Map the key column of the profile record batch to the key_name[+i] format
                    let key_column_array = Self::key_strings(&profile, key_column)?;

                    let updated_key_column =
                        Arc::new(Self::append_suffix(key_column_array, &format!("[+{}]", i)));

                    // Update the record batch key column
                    let profile =
                        Self::replace_column(&profile, key_column, updated_key_column).unwrap();

                    time_series_profiles.push(profile);
                }
                Ok(Some(OdvBatchType::TimeSeriesProfile(time_series_profiles)))
            }
            _ => Ok(None),
        }
    }

    /// The key column of `batch` as a `Utf8` array.
    fn key_strings<'a>(
        batch: &'a RecordBatch,
        key_column: &str,
    ) -> anyhow::Result<&'a StringArray> {
        let Some(column) = batch.column_by_name(key_column) else {
            anyhow::bail!("Key column '{}' not found in batch.", key_column);
        };
        match column.as_string_opt::<i32>() {
            Some(strings) => Ok(strings),
            None => anyhow::bail!(
                "Key column '{}' is {}, not Utf8.",
                key_column,
                column.data_type()
            ),
        }
    }

    fn append_suffix(arr: &StringArray, suffix: &str) -> StringArray {
        let len = arr.len();
        let mut builder = StringBuilder::new();

        for i in 0..len {
            if arr.is_null(i) {
                builder.append_null();
            } else {
                // arr.value(i) is &str
                let new_val = arr.value(i).to_string() + suffix;
                builder.append_value(&new_val);
            }
        }

        builder.finish()
    }

    fn replace_column(
        batch: &RecordBatch,
        col_name: &str,
        new_col: ArrayRef,
    ) -> anyhow::Result<RecordBatch> {
        let col_index = batch.schema().index_of(col_name)?;

        let schema = batch.schema();
        let mut new_fields = schema.fields().to_vec();
        let old_field = schema.field(col_index).clone();
        let new_field = old_field.with_data_type(new_col.data_type().clone());
        new_fields[col_index] = new_field.into();

        // Keep the metadata: the ODV file mapper checks the full input schema.
        let new_schema: SchemaRef = Arc::new(Schema::new_with_metadata(
            new_fields,
            schema.metadata().clone(),
        ));

        // 2) Build new columns Vec<ArrayRef>, swapping in new_col at position col_index.
        let mut new_columns = batch.columns().to_vec();
        new_columns[col_index] = new_col;

        // 3) Construct the new RecordBatch
        Ok(RecordBatch::try_new(new_schema, new_columns)?)
    }

    /// Checks if an array contains varying values
    ///
    /// # Arguments
    /// * `array` - Array to check for changes
    ///
    /// # Returns
    /// true if the array contains different values, false if all values are the same
    fn has_changes(array: &dyn arrow::array::Array) -> bool {
        if array.len() < 2 {
            return false; // If there's only one row, no changes are possible
        }

        // The partition kernel compares every type and treats a null as a value.
        let column: ArrayRef = arrow::array::make_array(array.to_data());
        match arrow::compute::kernels::partition::partition(&[column]) {
            Ok(partitions) => partitions.len() > 1,
            Err(_) => false,
        }
    }
}

/// Represents different types of ODV (Ocean Data View) data batches
#[derive(Debug)]
pub enum OdvBatchType {
    /// Data that could not be clearly classified as one specific type
    Ambiguous(RecordBatch),
    /// Time series data with measurements at fixed locations over time
    TimeSeries(RecordBatch),
    /// Vertical profile data at fixed locations
    Profile(RecordBatch),
    /// Moving trajectory data with changing positions and times
    Trajectory(RecordBatch),
    /// Trajectory with profile data
    TrajectoryProfile(Vec<RecordBatch>),
    /// Timeseries Profile
    TimeSeriesProfile(Vec<RecordBatch>),
}

/// File handler for writing ODV formatted data
///
/// Generic over type T which must implement OdvType to specify the data format
pub struct OdvFile<T: OdvType, W: Write> {
    /// Phantom data to track the ODV type parameter
    _type: std::marker::PhantomData<T>,
    /// CSV writer for the underlying file
    writer: arrow_csv::Writer<W>,
    /// Schema mapper to transform input data to ODV format
    schema_mapper: OdvBatchSchemaMapper,
}

impl<T: OdvType, W: Write> OdvFile<T, W> {
    /// Creates a new ODV file with the specified options and schema
    ///
    /// # Arguments
    /// * `path` - Path where the ODV file should be created
    /// * `options` - Configuration options for the ODV output
    /// * `input_schema` - Schema of the input data to be written
    ///
    /// # Returns
    /// Result containing the OdvFile or an error if creation fails
    pub fn new(
        mut writer: W,
        options: &OdvOptions,
        input_schema: arrow::datatypes::SchemaRef,
    ) -> anyhow::Result<Self> {
        let schema_mapper =
            OdvBatchSchemaMapper::new(T::map_schema(input_schema.clone()), options.clone())?;
        Self::write_header(&mut writer, options, &schema_mapper)?;

        Ok(Self {
            _type: std::marker::PhantomData,
            writer: arrow_csv::WriterBuilder::new()
                .with_header(true)
                .with_timestamp_format("%Y-%m-%dT%H:%M:%S%.3f".to_string())
                .with_timestamp_tz_format("%Y-%m-%dT%H:%M:%S%.3f".to_string())
                .with_datetime_format("%Y-%m-%dT%H:%M:%S%.3f".to_string())
                .with_delimiter(b'\t')
                .build(writer),
            schema_mapper,
        })
    }

    /// Writes the ODV header information to the file
    ///
    /// # Arguments
    /// * `writer` - File writer to output header
    /// * `options` - ODV configuration options
    /// * `output_schema` - Schema for the output data
    ///
    /// # Returns
    /// Result indicating success or error writing header
    fn write_header(
        writer: &mut W,
        options: &OdvOptions,
        schema_mapper: &OdvBatchSchemaMapper,
    ) -> anyhow::Result<()> {
        let output_schema = schema_mapper.output_schema();
        let input_schema = schema_mapper.input_schema();
        let projection = schema_mapper.projection();
        writeln!(writer, "//<Encoding>UTF-8</Encoding>")?;
        writeln!(writer, "//<DataField>Ocean</DataField>")?;
        writeln!(writer, "{}", T::type_header())?;
        writeln!(writer, "//")?;

        //Write required column header
        writeln!(
            writer,
            "{}",
            Self::meta_header(
                "Cruise",
                &options.qf_schema,
                &Self::arrow_to_value_type(
                    output_schema
                        .field_with_name("Cruise")
                        .expect("")
                        .data_type()
                )?,
                ""
            )
        )?;
        //Write required station header
        writeln!(
            writer,
            "{}",
            Self::meta_header("Station", &options.qf_schema, "INDEXED_TEXT", "")
        )?;
        //Write required station header
        writeln!(
            writer,
            "{}",
            Self::meta_header("Type", &options.qf_schema, "TEXT:2", "")
        )?;
        //Write longitude column
        writeln!(
            writer,
            "{}",
            Self::meta_header(
                "Longitude [degrees east]",
                &options.qf_schema,
                &Self::arrow_to_value_type(
                    output_schema
                        .field_with_name("Longitude [degrees east]")
                        .expect("")
                        .data_type()
                )?,
                &options.longitude_column.comment.as_deref().unwrap_or("")
            )
        )?;
        //Write latitude column
        writeln!(
            writer,
            "{}",
            Self::meta_header(
                "Latitude [degrees north]",
                &options.qf_schema,
                &Self::arrow_to_value_type(
                    output_schema
                        .field_with_name("Latitude [degrees north]")
                        .expect("")
                        .data_type()
                )?,
                &options.latitude_column.comment.as_deref().unwrap_or("")
            )
        )?;

        //Write all the metadata variables/columns
        for column in options.meta_columns.iter() {
            // Get the index using the column name from the input schema
            let (index, _) = input_schema
                .column_with_name(&column.column_name)
                .expect("Column not found in input schema.");
            let inverse_proj_index = projection
                .iter()
                .position(|&i| i == index)
                .expect("Column not found in projection.");

            let value_type = Self::arrow_to_value_type(
                input_schema
                    .field_with_name(&column.column_name)
                    .expect("Column not found in output schema.")
                    .data_type(),
            )?;

            writeln!(
                writer,
                "{}",
                Self::meta_header(
                    &output_schema.field(inverse_proj_index).name(),
                    &options.qf_schema,
                    &value_type,
                    &column.comment.as_deref().unwrap_or("")
                )
            )?;
        }

        writeln!(writer, "//")?;

        match T::file_type() {
            OdvFileType::Profiles => {
                //Write depth column
                let (index, _) = input_schema
                    .column_with_name(&options.depth_column.column_name)
                    .expect("Column not found in input schema.");
                let inverse_proj_index = projection
                    .iter()
                    .position(|&i| i == index)
                    .expect("Column not found in projection.");

                writeln!(
                    writer,
                    "{}",
                    Self::primary_data_header(
                        &output_schema.field(inverse_proj_index).name(),
                        &options.qf_schema,
                        &Self::arrow_to_value_type(
                            input_schema
                                .field_with_name(&options.depth_column.column_name)
                                .expect("")
                                .data_type()
                        )?,
                        &options.depth_column.comment.as_deref().unwrap_or(""),
                        "T"
                    )
                )?;

                //Write time column
                writeln!(
                    writer,
                    "{}",
                    Self::primary_data_header(
                        "time_ISO8601",
                        &options.qf_schema,
                        &Self::arrow_to_value_type(
                            input_schema
                                .field_with_name(&options.time_column.column_name)
                                .expect("Time column not found in input schema.")
                                .data_type()
                        )?,
                        options.time_column.comment.as_deref().unwrap_or(""),
                        "F"
                    )
                )?;
            }
            OdvFileType::TimeSeries | OdvFileType::Trajectories => {
                //Write depth column
                let (index, _) = input_schema
                    .column_with_name(&options.depth_column.column_name)
                    .expect("Column not found in input schema.");
                let inverse_proj_index = projection
                    .iter()
                    .position(|&i| i == index)
                    .expect("Column not found in projection.");

                writeln!(
                    writer,
                    "{}",
                    Self::primary_data_header(
                        &output_schema.field(inverse_proj_index).name(),
                        &options.qf_schema,
                        &Self::arrow_to_value_type(
                            input_schema
                                .field_with_name(&options.depth_column.column_name)
                                .expect("")
                                .data_type()
                        )?,
                        &options.depth_column.comment.as_deref().unwrap_or(""),
                        "F"
                    )
                )?;

                //Write time column
                writeln!(
                    writer,
                    "{}",
                    Self::primary_data_header(
                        "time_ISO8601",
                        &options.qf_schema,
                        &Self::arrow_to_value_type(
                            input_schema
                                .field_with_name(&options.time_column.column_name)
                                .expect("Time column not found in input schema.")
                                .data_type()
                        )?,
                        options.time_column.comment.as_deref().unwrap_or(""),
                        "T"
                    )
                )?;
            }
        }

        //Write all the data variables/columns
        for column in options.data_columns.iter() {
            let (index, _) = input_schema
                .column_with_name(&column.column_name)
                .expect("Column not found in input schema.");
            let inverse_proj_index = projection
                .iter()
                .position(|&i| i == index)
                .expect("Column not found in projection.");

            let value_type = Self::arrow_to_value_type(
                input_schema
                    .field_with_name(&column.column_name)
                    .expect("Column not found in output schema.")
                    .data_type(),
            )?;

            writeln!(
                writer,
                "{}",
                Self::data_header(
                    &output_schema.field(inverse_proj_index).name(),
                    &options.qf_schema,
                    &value_type,
                    &column.comment.as_deref().unwrap_or("")
                )
            )?;
        }

        writeln!(writer, "//")?;

        Ok(())
    }

    /// Converts Arrow data types to ODV value types
    ///
    /// # Arguments
    /// * `arrow_type` - Arrow data type to convert
    ///
    /// # Returns
    /// Result containing the ODV value type string or error if type is unsupported
    fn arrow_to_value_type(arrow_type: &DataType) -> anyhow::Result<String> {
        match arrow_type {
            DataType::Null => Ok("INDEXED_TEXT".to_string()),
            DataType::Boolean => Ok("INDEXED_TEXT".to_string()),
            DataType::Int8 => Ok("INTEGER".to_string()),
            DataType::Int16 => Ok("INTEGER".to_string()),
            DataType::Int32 => Ok("INTEGER".to_string()),
            DataType::Int64 => Ok("INTEGER".to_string()),
            DataType::UInt8 => Ok("INTEGER".to_string()),
            DataType::UInt16 => Ok("INTEGER".to_string()),
            DataType::UInt32 => Ok("INTEGER".to_string()),
            DataType::UInt64 => Ok("INTEGER".to_string()),
            DataType::Float32 => Ok("FLOAT".to_string()),
            DataType::Float64 => Ok("DOUBLE".to_string()),
            DataType::Timestamp(_, _) => Ok("DOUBLE".to_string()),
            DataType::Utf8 => Ok("INDEXED_TEXT".to_string()),
            dtype => anyhow::bail!("Unsupported data type for ODV export: {:?}", dtype),
        }
    }

    /// Generates the ODV header for a data variable
    ///
    /// # Arguments
    /// * `label` - Name of the variable
    /// * `qf_schema` - Quality flag schema
    /// * `value_type` - ODV value type
    /// * `comment` - Optional comment about the variable
    fn data_header(label: &str, qf_schema: &str, value_type: &str, comment: &str) -> String {
        const GENERIC_DATA_HEADER : &'static str = "//<DataVariable> label=\"$LABEL\" value_type=\"$VALUE_TYPE\" qf_schema=\"$QF_SCHEMA\" comment=\"$COMMENT\" </DataVariable>";

        let header = GENERIC_DATA_HEADER
            .replace("$LABEL", label)
            .replace("$VALUE_TYPE", value_type)
            .replace("$QF_SCHEMA", qf_schema)
            .replace("$COMMENT", comment);

        header
    }

    /// Generates the ODV header for a data variable
    ///
    /// # Arguments
    /// * `label` - Name of the variable
    /// * `qf_schema` - Quality flag schema
    /// * `value_type` - ODV value type
    /// * `comment` - Optional comment about the variable
    fn primary_data_header(
        label: &str,
        qf_schema: &str,
        value_type: &str,
        comment: &str,
        primary_variable: &str,
    ) -> String {
        const GENERIC_DATA_HEADER : &'static str = "//<DataVariable> label=\"$LABEL\" value_type=\"$VALUE_TYPE\" qf_schema=\"$QF_SCHEMA\" comment=\"$COMMENT\" is_primary_variable=\"$PRIMARY_VARIABLE\" </DataVariable>";

        let header = GENERIC_DATA_HEADER
            .replace("$LABEL", label)
            .replace("$VALUE_TYPE", value_type)
            .replace("$QF_SCHEMA", qf_schema)
            .replace("$COMMENT", comment)
            .replace("$PRIMARY_VARIABLE", primary_variable);

        header
    }

    /// Generates the ODV header for a metadata variable
    ///
    /// # Arguments
    /// * `label` - Name of the metadata variable
    /// * `qf_schema` - Quality flag schema
    /// * `value_type` - ODV value type
    /// * `comment` - Optional comment about the variable
    fn meta_header(label: &str, qf_schema: &str, value_type: &str, comment: &str) -> String {
        const GENERIC_META_HEADER: &'static str = "//<MetaVariable> label=\"$LABEL\" value_type=\"$VALUE_TYPE\" qf_schema=\"$QF_SCHEMA\" comment=\"$COMMENT\"</MetaVariable>";

        let header = GENERIC_META_HEADER
            .replace("$LABEL", label)
            .replace("$QF_SCHEMA", qf_schema)
            .replace("$VALUE_TYPE", value_type)
            .replace("$COMMENT", comment);

        header
    }

    /// Writes a record batch to the ODV file
    ///
    /// # Arguments
    /// * `batch` - Record batch to write
    ///
    /// # Returns
    /// Result indicating success or error writing batch
    pub fn write_batch(&mut self, batch: RecordBatch) -> anyhow::Result<()> {
        let batch = self.schema_mapper.map(T::map_batch(batch));
        self.writer.write(&batch)?;
        Ok(())
    }

    /// Finishes writing and returns the underlying file
    pub fn finish(self) -> anyhow::Result<W> {
        Ok(self.writer.into_inner())
    }
}

/// Generates a column name with optional units
///
/// # Arguments
/// * `name` - Base name of the column
/// * `units` - Optional units to append in brackets
///
/// # Returns
/// Column name with units if provided, otherwise just the name
fn generate_column_name<S: AsRef<str>>(name: &str, units: Option<S>) -> String {
    match units {
        Some(units) => format!("{} [{}]", name, units.as_ref()),
        None => name.to_string(),
    }
}

pub enum OdvFileType {
    Profiles,
    TimeSeries,
    Trajectories,
}

/// Trait defining behavior for different ODV data types
pub trait OdvType {
    fn file_type() -> OdvFileType;
    /// Returns the ODV type header string
    fn type_header() -> String;
    fn map_schema(schema: SchemaRef) -> SchemaRef {
        let mut fields = schema.fields().to_vec();
        fields.push(Arc::new(Field::new("Station", DataType::Int64, false)));
        fields.push(Arc::new(Field::new("Type", DataType::Utf8, false)));
        Arc::new(Schema::new(fields))
    }

    fn map_batch(record_batch: RecordBatch) -> RecordBatch {
        Self::map_type(Self::map_station(record_batch))
    }

    /// Maps station information into a record batch
    ///
    /// # Arguments
    /// * `record_batch` - Input batch to add station info to
    ///
    /// # Returns
    /// New record batch with station column added
    fn map_station(record_batch: RecordBatch) -> RecordBatch {
        let mut fields = record_batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("Station", DataType::Int64, false)));

        let mut arrays = record_batch.columns().to_vec();
        let station = arrow::array::Int64Array::from(vec![1; record_batch.num_rows()]);
        arrays.push(Arc::new(station) as Arc<dyn arrow::array::Array>);

        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .expect("Mapping of station number failed.")
    }

    /// Maps type information into a record batch
    ///
    /// # Arguments
    /// * `record_batch` - Input batch to add type info to
    ///
    /// # Returns
    /// New record batch with type column added
    fn map_type(record_batch: RecordBatch) -> RecordBatch {
        let mut fields = record_batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("Type", DataType::Utf8, false)));

        let mut arrays = record_batch.columns().to_vec();
        let _type = arrow::array::StringArray::from(vec!["*"; record_batch.num_rows()]);
        arrays.push(Arc::new(_type) as Arc<dyn arrow::array::Array>);

        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .expect("Mapping of type number failed.")
    }
}

/// ODV Profile data type
pub struct Profiles;
impl OdvType for Profiles {
    fn type_header() -> String {
        format!("//<DataType>Profiles</DataType>")
    }
    fn file_type() -> OdvFileType {
        OdvFileType::Profiles
    }
}

/// ODV Time Series data type
pub struct TimeSeries;
impl OdvType for TimeSeries {
    fn type_header() -> String {
        format!("//<DataType>TimeSeries</DataType>")
    }
    fn file_type() -> OdvFileType {
        OdvFileType::TimeSeries
    }
}

/// ODV Trajectory data type
pub struct Trajectories;
impl OdvType for Trajectories {
    fn file_type() -> OdvFileType {
        OdvFileType::Trajectories
    }
    fn type_header() -> String {
        format!("//<DataType>Trajectories</DataType>")
    }

    fn map_station(record_batch: RecordBatch) -> RecordBatch {
        //Add the station column as an incremental number for each row
        let len = record_batch.num_rows();
        let station = arrow::array::Int64Array::from((1..len as i64 + 1).collect::<Vec<i64>>());

        let mut fields = record_batch.schema().fields().to_vec();
        fields.push(Arc::new(Field::new("Station", DataType::Int64, false)));

        let mut arrays = record_batch.columns().to_vec();
        arrays.push(Arc::new(station) as Arc<dyn arrow::array::Array>);
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .expect("Mapping of station number failed.")
    }
}

/// ODV Error data type for problematic data
pub struct Error;
impl OdvType for Error {
    fn type_header() -> String {
        format!("//<DataType>Error</DataType>")
    }
    fn file_type() -> OdvFileType {
        OdvFileType::Profiles
    }
}
/// A schema mapper that handles the transformation of input Arrow record batches to ODV-compatible formats.
/// This struct maintains the mapping between input and output schemas and handles column projections.
pub struct OdvBatchSchemaMapper {
    /// The original input schema from the source data
    input_schema: SchemaRef,
    /// The transformed schema that matches ODV format requirements
    output_schema: SchemaRef,
    /// Column indices used for projecting input data to output format
    projection: Arc<[usize]>,
}

impl OdvBatchSchemaMapper {
    /// Creates a new ODV batch schema mapper with the given input schema and ODV options.
    ///
    /// This function:
    /// 1. Maps required ODV columns (Cruise, Station, Type, Time, Longitude, Latitude)
    /// 2. Handles data columns including their quality flags if specified
    /// 3. Maps metadata columns
    /// 4. Creates projection indices for efficient data transformation
    ///
    /// # Arguments
    /// * `input_schema` - The schema of the input data
    /// * `odv_options` - Configuration options for ODV output format
    ///
    /// # Returns
    /// A Result containing the new OdvBatchSchemaMapper or an error if schema mapping fails
    pub fn new(input_schema: SchemaRef, odv_options: OdvOptions) -> anyhow::Result<Self> {
        //Get the projection to create the output schema
        let mut output_fields = vec![];
        let mut projection = vec![];

        let (projection_idx, field) = input_schema
            .column_with_name(&odv_options.key_column)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Key column '{}' not found in input schema.",
                    odv_options.key_column
                )
            })?;

        projection.push(projection_idx);
        output_fields.push(field.clone().with_name("Cruise"));

        let (projection_idx, field) = input_schema
            .column_with_name("Station")
            .ok_or_else(|| anyhow::anyhow!("Station column not found in input schema.",))?;

        projection.push(projection_idx);
        output_fields.push(field.clone().with_name("Station"));

        let (projection_idx, field) = input_schema
            .column_with_name("Type")
            .ok_or_else(|| anyhow::anyhow!("Type column not found in input schema.",))?;

        projection.push(projection_idx);
        output_fields.push(field.clone().with_name("Type"));

        let (projection_idx, field) = input_schema
            .column_with_name(&odv_options.time_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Time column '{}' not found in input schema.",
                    odv_options.time_column.column_name
                )
            })?;

        projection.push(projection_idx);
        // The ODV spreadsheet specification spells the time column label in lower case.
        output_fields.push(field.clone().with_name("yyyy-mm-ddThh:mm:ss.sss"));

        let (projection_idx, field) = input_schema
            .column_with_name(&odv_options.longitude_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Longitude column '{}' not found in input schema.",
                    odv_options.longitude_column.column_name
                )
            })?;

        projection.push(projection_idx);
        output_fields.push(field.clone().with_name("Longitude [degrees east]"));

        let (projection_idx, field) = input_schema
            .column_with_name(&odv_options.latitude_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Latitude column '{}' not found in input schema.",
                    odv_options.latitude_column.column_name
                )
            })?;

        projection.push(projection_idx);
        output_fields.push(field.clone().with_name("Latitude [degrees north]"));

        //Write time column
        let (projection_idx, field) = input_schema
            .column_with_name(&odv_options.time_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Time column '{}' not found in input schema.",
                    odv_options.time_column.column_name
                )
            })?;

        projection.push(projection_idx);
        output_fields.push(field.clone().with_name("time_ISO8601"));

        if let Some(time_qc_col) = odv_options.time_column.qf_column {
            let (projection_idx, field) =
                input_schema.column_with_name(&time_qc_col).ok_or_else(|| {
                    anyhow::anyhow!(
                        "Time QF column '{}' not found in input schema.",
                        time_qc_col
                    )
                })?;

            projection.push(projection_idx);
            output_fields.push(field.clone().with_name(format!(
                "QV:{}:{}",
                odv_options.qf_schema, odv_options.time_column.column_name
            )));
        }

        let (projection_idx, field) = input_schema
            .column_with_name(&odv_options.depth_column.column_name)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "Depth column '{}' not found in input schema.",
                    odv_options.depth_column.column_name
                )
            })?;
        let depth_column_name = generate_column_name(
            &odv_options.depth_column.column_name,
            odv_options.depth_column.units.as_deref(),
        );
        projection.push(projection_idx);
        output_fields.push(field.clone().with_name(depth_column_name));

        if let Some(depth_qc_col) = odv_options.depth_column.qf_column {
            let (projection_idx, field) =
                input_schema
                    .column_with_name(&depth_qc_col)
                    .ok_or_else(|| {
                        anyhow::anyhow!(
                            "Depth QF column '{}' not found in input schema.",
                            depth_qc_col
                        )
                    })?;

            projection.push(projection_idx);
            output_fields.push(field.clone().with_name(format!(
                "QV:{}:{}",
                odv_options.qf_schema, odv_options.depth_column.column_name
            )));
        }

        for data_column in odv_options.data_columns.iter() {
            let (projection_idx, field) = input_schema
                .column_with_name(&data_column.column_name)
                .ok_or_else(|| {
                anyhow::anyhow!(
                    "Data column '{}' not found in input schema.",
                    data_column.column_name
                )
            })?;
            let column_name =
                generate_column_name(&data_column.column_name, data_column.units.as_deref());
            projection.push(projection_idx);
            output_fields.push(field.clone().with_name(column_name.clone()));

            if let Some(qf_col) = &data_column.qf_column {
                let (projection_idx, field) =
                    input_schema.column_with_name(qf_col).ok_or_else(|| {
                        anyhow::anyhow!("QF column '{}' not found in input schema.", qf_col)
                    })?;

                projection.push(projection_idx);
                output_fields.push(
                    field
                        .clone()
                        .with_name(format!("QV:{}:{}", odv_options.qf_schema, column_name)),
                );
            }
        }

        for meta_column in &odv_options.meta_columns {
            let (projection_idx, field) = input_schema
                .column_with_name(&meta_column.column_name)
                .ok_or_else(|| {
                anyhow::anyhow!(
                    "Meta column '{}' not found in input schema.",
                    meta_column.column_name
                )
            })?;
            let column_name =
                generate_column_name(&meta_column.column_name, meta_column.units.as_deref());
            projection.push(projection_idx);
            output_fields.push(field.clone().with_name(column_name));
        }

        let output_schema = Arc::new(Schema::new(output_fields));

        Ok(Self {
            input_schema,
            output_schema,
            projection: projection.into(),
        })
    }

    /// Returns a reference to the output schema that will be used for ODV data.
    ///
    /// # Returns
    /// A cloned reference to the output schema
    pub fn output_schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    pub fn input_schema(&self) -> SchemaRef {
        self.input_schema.clone()
    }

    pub fn projection(&self) -> Arc<[usize]> {
        self.projection.clone()
    }

    /// Maps an input record batch to the ODV output format using the configured schema mapping.
    ///
    /// # Arguments
    /// * `batch` - The input record batch to transform
    ///
    /// # Returns
    /// A new record batch with the ODV-compatible schema
    ///
    /// # Panics
    /// Will panic if the input batch schema doesn't match the expected input schema
    pub fn map(&self, batch: RecordBatch) -> RecordBatch {
        assert_eq!(
            &batch.schema(),
            &self.input_schema,
            "Batch schema does not match expected input schema. This is a bug."
        );
        let projected_batch = batch.project(&self.projection).unwrap();
        let arrays = projected_batch.columns().to_vec();
        RecordBatch::try_new(self.output_schema.clone(), arrays).unwrap()
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::*;
    use arrow::datatypes::*;
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    use crate::writer::AsyncOdvWriter;
    use crate::writer::OdvOptions;

    use super::OdvBatchType;
    use super::{ColumnInfo, OdvBatchSchemaMapper, OdvFile, Profiles, Trajectories};

    /// A user-facing input schema (before `map_schema` adds Station/Type).
    fn user_input_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("Cruise", DataType::Utf8, true),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Utf8, true),
            Field::new("Longitude [degrees east]", DataType::Float64, true),
            Field::new("Latitude [degrees north]", DataType::Float64, true),
            Field::new("Depth [m]", DataType::Float64, true),
        ]))
    }

    fn user_input_batch(schema: &SchemaRef) -> RecordBatch {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["2020-01-01T00:00:00.000"])),
                Arc::new(Float64Array::from(vec![1.5])),
                Arc::new(Float64Array::from(vec![2.5])),
                Arc::new(Float64Array::from(vec![10.0])),
            ],
        )
        .unwrap()
    }

    /// Writes `batch` through [`AsyncOdvWriter`] and returns the named file of the archive.
    async fn write_and_extract(schema: SchemaRef, batch: RecordBatch, entry: &str) -> String {
        use std::io::Read;

        let mut writer = AsyncOdvWriter::new_from_dyn(
            futures::io::Cursor::new(Vec::new()),
            schema,
            OdvOptions::default(),
        )
        .await
        .expect("writer");
        writer.write(batch).await.expect("write");
        let archive = writer.finish().await.expect("finish").into_inner();

        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(archive)).expect("a zip");
        let mut text = String::new();
        zip.by_name(entry)
            .expect("archive entry")
            .read_to_string(&mut text)
            .unwrap();
        text
    }

    /// The reader recovers the types the writer declares, so an export reads back typed.
    #[tokio::test]
    async fn a_written_profile_reads_back_with_its_declared_types() {
        let schema = user_input_schema();
        let profile =
            write_and_extract(schema.clone(), user_input_batch(&schema), "profile.txt").await;

        let stream =
            futures::stream::iter(vec![Ok::<_, std::io::Error>(bytes::Bytes::from(profile))]);
        let mapper = crate::reader::AsyncOdvDecoder::decode_schema_mapper(stream)
            .await
            .expect("the written file should parse");
        let read_schema = mapper.output_schema();

        let depth = read_schema
            .field_with_name("Depth")
            .expect("the depth column");
        assert_eq!(depth.data_type(), &DataType::Float64, "declared DOUBLE");
        let time = read_schema
            .field_with_name("yyyy-mm-ddThh:mm:ss.sss")
            .expect("the ODV time column");
        assert!(
            matches!(time.data_type(), DataType::Timestamp(_, _)),
            "{time:?}"
        );
    }

    /// Writes `batches` with `options` and returns the named files of the archive.
    async fn write_batches(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        options: OdvOptions,
        entries: &[&str],
    ) -> Vec<String> {
        use std::io::Read;

        let mut writer =
            AsyncOdvWriter::new_from_dyn(futures::io::Cursor::new(Vec::new()), schema, options)
                .await
                .expect("writer");
        for batch in batches {
            writer.write(batch).await.expect("write");
        }
        let archive = writer.finish().await.expect("finish").into_inner();
        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(archive)).expect("a zip");
        let mut texts = vec![];
        for entry in entries {
            let mut text = String::new();
            zip.by_name(entry)
                .expect("archive entry")
                .read_to_string(&mut text)
                .unwrap();
            texts.push(text);
        }
        texts
    }

    fn station_schema(key_type: DataType, time_type: DataType) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("Cruise", key_type, true),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", time_type, true),
            Field::new("Longitude [degrees east]", DataType::Float64, true),
            Field::new("Latitude [degrees north]", DataType::Float64, true),
            Field::new("Depth [m]", DataType::Float64, true),
            Field::new("featureType", DataType::Utf8, true),
        ]))
    }

    fn data_lines(text: &str) -> usize {
        let mut count = 0;
        for line in text.lines() {
            if !line.starts_with("//") && !line.starts_with("Cruise") && !line.is_empty() {
                count += 1;
            }
        }
        count
    }

    /// A UTC timestamp column writes without a format error.
    #[tokio::test]
    async fn utc_timestamp_column_writes() {
        let schema = station_schema(
            DataType::Utf8,
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1"])) as ArrayRef,
                Arc::new(TimestampMillisecondArray::from(vec![0]).with_timezone("UTC")),
                Arc::new(Float64Array::from(vec![1.5])),
                Arc::new(Float64Array::from(vec![2.5])),
                Arc::new(Float64Array::from(vec![10.0])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
        )
        .unwrap();
        let texts =
            write_batches(schema, vec![batch], OdvOptions::default(), &["profile.txt"]).await;
        assert!(texts[0].contains("1970-01-01T00:00:00.000"), "{}", texts[0]);
    }

    /// A numeric key column splits into profiles without a panic.
    #[tokio::test]
    async fn integer_key_column_splits_profiles() {
        let schema = station_schema(DataType::Int64, DataType::Utf8);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![7, 7])) as ArrayRef,
                Arc::new(StringArray::from(vec![
                    "2020-01-01T00:00:00.000",
                    "2020-01-02T00:00:00.000",
                ])),
                Arc::new(Float64Array::from(vec![1.5, 1.6])),
                Arc::new(Float64Array::from(vec![2.5, 2.6])),
                Arc::new(Float64Array::from(vec![10.0, 10.0])),
                Arc::new(StringArray::from(vec!["trajectoryProfile"; 2])),
            ],
        )
        .unwrap();
        let mut options = OdvOptions::default();
        options.feature_type_column = Some("featureType".to_string());
        let texts = write_batches(schema, vec![batch], options, &["profile.txt"]).await;
        assert!(texts[0].contains("7[+0]"), "{}", texts[0]);
        assert!(texts[0].contains("7[+1]"), "{}", texts[0]);
    }

    /// A station that spans two input batches is classified once, as a whole.
    #[tokio::test]
    async fn station_across_batches_is_classified_once() {
        let schema = station_schema(DataType::Utf8, DataType::Utf8);
        let mut batches = vec![];
        for time in ["2020-01-01T00:00:00.000", "2020-01-02T00:00:00.000"] {
            batches.push(
                RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(StringArray::from(vec!["c1"])) as ArrayRef,
                        Arc::new(StringArray::from(vec![time])),
                        Arc::new(Float64Array::from(vec![1.5])),
                        Arc::new(Float64Array::from(vec![2.5])),
                        Arc::new(Float64Array::from(vec![10.0])),
                        Arc::new(StringArray::from(vec![None::<&str>])),
                    ],
                )
                .unwrap(),
            );
        }
        let texts = write_batches(
            schema,
            batches,
            OdvOptions::default(),
            &["profile.txt", "timeseries.txt"],
        )
        .await;
        assert_eq!(data_lines(&texts[0]), 0, "{}", texts[0]);
        assert_eq!(data_lines(&texts[1]), 2, "{}", texts[1]);
    }

    /// Parquet written by pandas or pyarrow holds `LargeUtf8` strings. The writer takes them.
    #[tokio::test]
    async fn async_writer_takes_large_utf8_strings() {
        use std::io::Read;

        let schema = Arc::new(Schema::new(vec![
            Field::new("Cruise", DataType::LargeUtf8, true),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Utf8, true),
            Field::new("Longitude [degrees east]", DataType::Float64, true),
            Field::new("Latitude [degrees north]", DataType::Float64, true),
            Field::new("Depth [m]", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(LargeStringArray::from(vec!["c1", "c1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["2020-01-01T00:00:00.000"; 2])),
                Arc::new(Float64Array::from(vec![1.5, 1.5])),
                Arc::new(Float64Array::from(vec![2.5, 2.5])),
                Arc::new(Float64Array::from(vec![10.0, 20.0])),
            ],
        )
        .unwrap();

        let mut writer = AsyncOdvWriter::new_from_dyn(
            futures::io::Cursor::new(Vec::new()),
            schema,
            OdvOptions::default(),
        )
        .await
        .expect("a LargeUtf8 column should be accepted");
        writer.write(batch).await.expect("write");
        let archive = writer.finish().await.expect("finish").into_inner();

        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(archive)).expect("a zip");
        let mut profile = String::new();
        zip.by_name("profile.txt")
            .expect("profile.txt")
            .read_to_string(&mut profile)
            .unwrap();
        assert!(
            profile.lines().any(|line| line.starts_with("c1\t")),
            "{profile}"
        );
    }

    #[test]
    fn odv_file_writes_profiles_header_and_data() {
        let schema = user_input_schema();
        let opts = OdvOptions::default();

        let mut file =
            OdvFile::<Profiles, Vec<u8>>::new(Vec::new(), &opts, schema.clone()).unwrap();
        file.write_batch(user_input_batch(&schema)).unwrap();
        let text = String::from_utf8(file.finish().unwrap()).unwrap();

        // ODV preamble + type header.
        assert!(text.contains("//<Encoding>UTF-8</Encoding>"));
        assert!(text.contains("//<DataType>Profiles</DataType>"));
        // Required metadata variables.
        assert!(text.contains("<MetaVariable> label=\"Cruise\""));
        assert!(text.contains("<MetaVariable> label=\"Station\""));
        // Depth is the primary variable for profiles.
        assert!(text.contains("is_primary_variable=\"T\""));
        assert!(text.contains("time_ISO8601"));
        // Float64 columns map to ODV value_type DOUBLE.
        assert!(text.contains("value_type=\"DOUBLE\""));
        // The data row is written via the CSV writer.
        assert!(text.contains("c1"));
    }

    #[test]
    fn odv_file_writes_trajectories_header() {
        // Trajectories take the TimeSeries|Trajectories header branch (time is the
        // primary variable, marked "T").
        let schema = user_input_schema();
        let opts = OdvOptions::default();

        let mut file =
            OdvFile::<Trajectories, Vec<u8>>::new(Vec::new(), &opts, schema.clone()).unwrap();
        file.write_batch(user_input_batch(&schema)).unwrap();
        let text = String::from_utf8(file.finish().unwrap()).unwrap();

        assert!(text.contains("//<DataType>Trajectories</DataType>"));
        assert!(text.contains("is_primary_variable=\"T\""));
    }

    #[test]
    fn try_from_arrow_schema_classifies_data_and_meta_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("temperature", DataType::Float64, true),
            Field::new("temperature_qf", DataType::Utf8, true),
            Field::new("salinity", DataType::Float64, true),
            Field::new("platform", DataType::Utf8, true),
        ]));

        let opts = OdvOptions::try_from_arrow_schema(schema).unwrap();

        // A column with a sibling `_qf`/`_qc` column becomes a data column.
        assert_eq!(opts.data_columns.len(), 1);
        assert_eq!(opts.data_columns[0].column_name, "temperature");
        assert_eq!(
            opts.data_columns[0].qf_column.as_deref(),
            Some("temperature_qf")
        );

        // Columns with no quality flag become metadata columns; the `_qf` column
        // itself is skipped.
        let meta: Vec<&str> = opts
            .meta_columns
            .iter()
            .map(|c| c.column_name.as_str())
            .collect();
        assert_eq!(meta, vec!["salinity", "platform"]);
    }

    #[test]
    fn default_options_use_seadatanet_conventions() {
        let opts = OdvOptions::default();
        assert_eq!(opts.key_column, "Cruise");
        assert_eq!(opts.qf_schema, "SEADATANET");
        assert_eq!(opts.depth_column.column_name, "Depth [m]");
        assert_eq!(opts.latitude_column.column_name, "Latitude [degrees north]");
        assert!(opts.data_columns.is_empty());
        assert!(opts.meta_columns.is_empty());
    }

    #[test]
    fn builder_methods_override_fields() {
        let ci = ColumnInfo {
            column_name: "lon".to_string(),
            comment: None,
            significant_digits: None,
            qf_column: None,
            units: None,
        };
        let opts = OdvOptions::default()
            .with_longitude_column(ci)
            .with_key_column("KEY".to_string())
            .with_qf_schema("CUSTOM".to_string());

        assert_eq!(opts.longitude_column.column_name, "lon");
        assert_eq!(opts.key_column, "KEY");
        assert_eq!(opts.qf_schema, "CUSTOM");
    }

    fn required_input_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("Cruise", DataType::Utf8, true),
            Field::new("Station", DataType::Utf8, true),
            Field::new("Type", DataType::Utf8, true),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Utf8, true),
            Field::new("Longitude [degrees east]", DataType::Float64, true),
            Field::new("Latitude [degrees north]", DataType::Float64, true),
            Field::new("Depth [m]", DataType::Float64, true),
        ]))
    }

    #[test]
    fn batch_schema_mapper_projects_and_renames() {
        let input_schema = required_input_schema();
        let mapper =
            OdvBatchSchemaMapper::new(input_schema.clone(), OdvOptions::default()).unwrap();

        // Required columns expand to: Cruise, Station, Type, date, longitude,
        // latitude, time_ISO8601, depth.
        assert_eq!(mapper.projection().len(), 8);
        let out = mapper.output_schema();
        let names: Vec<&str> = out.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names.len(), 8);
        assert!(names.contains(&"Cruise"));
        assert!(names.contains(&"time_ISO8601"));
        assert!(names.contains(&"Longitude [degrees east]"));

        let batch = RecordBatch::try_new(
            input_schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["c1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["s1"])),
                Arc::new(StringArray::from(vec!["B"])),
                Arc::new(StringArray::from(vec!["2020-01-01T00:00:00.000"])),
                Arc::new(Float64Array::from(vec![1.5])),
                Arc::new(Float64Array::from(vec![2.5])),
                Arc::new(Float64Array::from(vec![10.0])),
            ],
        )
        .unwrap();

        let mapped = mapper.map(batch);
        assert_eq!(mapped.num_columns(), 8);
        assert_eq!(mapped.num_rows(), 1);
        assert_eq!(mapped.schema(), out);
        // The Cruise column is the first projected column and keeps its value.
        let cruise = mapped
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(cruise.value(0), "c1");
    }

    #[test]
    fn batch_schema_mapper_errors_on_missing_required_column() {
        // Only the key column is present; Station/Type/etc. are missing.
        let input_schema = Arc::new(Schema::new(vec![Field::new(
            "Cruise",
            DataType::Utf8,
            true,
        )]));
        assert!(OdvBatchSchemaMapper::new(input_schema, OdvOptions::default()).is_err());
    }

    // ── has_changes ────────────────────────────────────────────────────

    #[test]
    fn has_changes_detects_variation_across_types() {
        type W = AsyncOdvWriter<Vec<u8>>;

        // Single-element and constant arrays report no change.
        assert!(!W::has_changes(&Float64Array::from(vec![1.0])));
        assert!(!W::has_changes(&Float64Array::from(vec![1.0, 1.0, 1.0])));
        assert!(W::has_changes(&Float64Array::from(vec![1.0, 2.0, 1.0])));

        // Works for integer, string and timestamp columns too.
        assert!(W::has_changes(&Int64Array::from(vec![1, 1, 2])));
        assert!(!W::has_changes(&StringArray::from(vec!["a", "a"])));
        assert!(W::has_changes(&StringArray::from(vec!["a", "b"])));
        assert!(W::has_changes(&TimestampSecondArray::from(vec![10, 20])));

        // A null next to a value is a change; two nulls are not.
        assert!(W::has_changes(&Float64Array::from(vec![Some(1.0), None])));
        assert!(!W::has_changes(&Float64Array::from(vec![
            None::<f64>,
            None
        ])));
        // Types outside the old fixed list count too.
        assert!(W::has_changes(&Date32Array::from(vec![1, 2])));
    }

    // ── key_batches ────────────────────────────────────────────────────

    #[test]
    fn key_batches_splits_on_contiguous_key_runs() {
        type W = AsyncOdvWriter<Vec<u8>>;
        let schema = Arc::new(Schema::new(vec![
            Field::new("Cruise", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        // partition() splits on adjacent runs, so a repeated key that reappears
        // after another key produces a separate batch.
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "a", "b", "a"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            ],
        )
        .unwrap();

        let opts = OdvOptions::default().with_key_column("Cruise".to_string());
        let batches = W::key_batches(batch, &opts).unwrap();
        let sizes: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
        assert_eq!(sizes, vec![2, 1, 1]);
    }

    #[test]
    fn key_batches_errors_when_key_column_absent() {
        type W = AsyncOdvWriter<Vec<u8>>;
        let schema = Arc::new(Schema::new(vec![Field::new(
            "other",
            DataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap();
        let opts = OdvOptions::default().with_key_column("Cruise".to_string());
        let err = W::key_batches(batch, &opts).unwrap_err();
        assert!(err.to_string().contains("Key column 'Cruise' not found"));
    }

    // ── classify_batch ─────────────────────────────────────────────────

    /// Build a batch shaped for the default ODV column names.
    fn classify_batch_fixture(
        lon: Vec<f64>,
        lat: Vec<f64>,
        time: Vec<&str>,
        depth: Vec<f64>,
    ) -> RecordBatch {
        let n = lon.len();
        let schema = Arc::new(Schema::new(vec![
            Field::new("Cruise", DataType::Utf8, false),
            Field::new("Longitude [degrees east]", DataType::Float64, false),
            Field::new("Latitude [degrees north]", DataType::Float64, false),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Utf8, false),
            Field::new("Depth [m]", DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["c1"; n])) as ArrayRef,
                Arc::new(Float64Array::from(lon)),
                Arc::new(Float64Array::from(lat)),
                Arc::new(StringArray::from(time)),
                Arc::new(Float64Array::from(depth)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn classify_batch_distinguishes_odv_feature_types() {
        type W = AsyncOdvWriter<Vec<u8>>;
        let opts = OdvOptions::default();

        // Fixed position + time, varying depth ⇒ Profile.
        let profile = classify_batch_fixture(
            vec![1.0, 1.0],
            vec![2.0, 2.0],
            vec!["t0", "t0"],
            vec![10.0, 20.0],
        );
        assert!(matches!(
            W::classify_batch(profile, &opts, &mut None, &mut None).unwrap(),
            OdvBatchType::Profile(_)
        ));

        // Fixed position, varying time, fixed depth ⇒ TimeSeries.
        let ts = classify_batch_fixture(
            vec![1.0, 1.0],
            vec![2.0, 2.0],
            vec!["t0", "t1"],
            vec![10.0, 10.0],
        );
        assert!(matches!(
            W::classify_batch(ts, &opts, &mut None, &mut None).unwrap(),
            OdvBatchType::TimeSeries(_)
        ));

        // Moving position, varying time, fixed depth ⇒ Trajectory.
        let traj = classify_batch_fixture(
            vec![1.0, 2.0],
            vec![2.0, 3.0],
            vec!["t0", "t1"],
            vec![10.0, 10.0],
        );
        assert!(matches!(
            W::classify_batch(traj, &opts, &mut None, &mut None).unwrap(),
            OdvBatchType::Trajectory(_)
        ));

        // Everything varies ⇒ Ambiguous (written to the error file).
        let ambiguous = classify_batch_fixture(
            vec![1.0, 2.0],
            vec![2.0, 3.0],
            vec!["t0", "t1"],
            vec![10.0, 20.0],
        );
        assert!(matches!(
            W::classify_batch(ambiguous, &opts, &mut None, &mut None).unwrap(),
            OdvBatchType::Ambiguous(_)
        ));

        // A single, unvarying row defaults to Profile.
        let single = classify_batch_fixture(vec![1.0], vec![2.0], vec!["t0"], vec![10.0]);
        assert!(matches!(
            W::classify_batch(single, &opts, &mut None, &mut None).unwrap(),
            OdvBatchType::Profile(_)
        ));
    }

    #[test]
    fn classify_batch_errors_on_missing_geo_column() {
        type W = AsyncOdvWriter<Vec<u8>>;
        // Missing the longitude column the default options expect.
        let schema = Arc::new(Schema::new(vec![
            Field::new("Latitude [degrees north]", DataType::Float64, false),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Utf8, false),
            Field::new("Depth [m]", DataType::Float64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Float64Array::from(vec![2.0])) as ArrayRef,
                Arc::new(StringArray::from(vec!["t0"])),
                Arc::new(Float64Array::from(vec![10.0])),
            ],
        )
        .unwrap();
        let err =
            W::classify_batch(batch, &OdvOptions::default(), &mut None, &mut None).unwrap_err();
        assert!(err.to_string().contains("Longitude column"));
    }

    #[test]
    fn feature_type_column_overrides_heuristic_classification() {
        type W = AsyncOdvWriter<Vec<u8>>;
        // A batch that would otherwise be Ambiguous (all axes vary) is forced to
        // TimeSeries by an explicit featureType column.
        let schema = Arc::new(Schema::new(vec![
            Field::new("Cruise", DataType::Utf8, false),
            Field::new("Longitude [degrees east]", DataType::Float64, false),
            Field::new("Latitude [degrees north]", DataType::Float64, false),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Utf8, false),
            Field::new("Depth [m]", DataType::Float64, false),
            Field::new("featureType", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["c1", "c1"])) as ArrayRef,
                Arc::new(Float64Array::from(vec![1.0, 2.0])),
                Arc::new(Float64Array::from(vec![2.0, 3.0])),
                Arc::new(StringArray::from(vec!["t0", "t1"])),
                Arc::new(Float64Array::from(vec![10.0, 20.0])),
                Arc::new(StringArray::from(vec!["timeSeries", "timeSeries"])),
            ],
        )
        .unwrap();

        let mut opts = OdvOptions::default();
        opts.feature_type_column = Some("featureType".to_string());
        assert!(matches!(
            W::classify_batch(batch, &opts, &mut None, &mut None).unwrap(),
            OdvBatchType::TimeSeries(_)
        ));
    }

    // ── try_from_arrow_schema ──────────────────────────────────────────

    #[test]
    fn try_from_arrow_schema_recognises_qc_suffix_and_skips_core_columns() {
        // `_qc` (not just `_qf`) marks a data column; the core coordinate/time/
        // depth/key columns are never treated as data or metadata.
        let schema = Arc::new(Schema::new(vec![
            Field::new("Cruise", DataType::Utf8, true),
            Field::new("Depth [m]", DataType::Float64, true),
            Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Utf8, true),
            Field::new("Latitude [degrees north]", DataType::Float64, true),
            Field::new("Longitude [degrees east]", DataType::Float64, true),
            Field::new("oxygen", DataType::Float64, true),
            Field::new("oxygen_qc", DataType::Utf8, true),
        ]));

        let opts = OdvOptions::try_from_arrow_schema(schema).unwrap();

        assert_eq!(opts.data_columns.len(), 1);
        assert_eq!(opts.data_columns[0].column_name, "oxygen");
        assert_eq!(opts.data_columns[0].qf_column.as_deref(), Some("oxygen_qc"));
        // No stray metadata columns: the core ODV columns are all excluded.
        assert!(
            opts.meta_columns.is_empty(),
            "core columns should not become metadata: {:?}",
            opts.meta_columns
        );
    }

    // #[test]
    // fn test_key_batches() {
    //     let schema = Schema::new(vec![
    //         Field::new("key", DataType::Utf8, false),
    //         Field::new("value", DataType::Int64, false),
    //     ]);
    //     let batch = RecordBatch::try_new(
    //         Arc::new(schema),
    //         vec![
    //             Arc::new(arrow::array::StringArray::from(vec!["a", "a", "b", "b"])),
    //             Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
    //         ],
    //     )
    //     .unwrap();

    //     let options = OdvOptions::default().with_key_column("key".to_string());

    //     let result = AsyncOdvWriter::key_batches(batch, &options).unwrap();

    //     assert_eq!(result.len(), 2);
    //     assert_eq!(result[0].num_rows(), 2);
    //     assert_eq!(result[1].num_rows(), 2);
    // }

    // #[test]
    // fn test_classify_batch() {
    //     let schema = Schema::new(vec![
    //         Field::new("Cruise", DataType::Utf8, false),
    //         Field::new("Longitude [degrees east]", DataType::Float64, false),
    //         Field::new("Latitude [degrees north]", DataType::Float64, false),
    //         Field::new("yyyy-MM-ddTHH:mm:ss.SSS", DataType::Int64, false),
    //         Field::new("Depth [m]", DataType::Float64, false),
    //     ]);

    //     // Test Profile
    //     let profile_batch = RecordBatch::try_new(
    //         Arc::new(schema.clone()),
    //         vec![
    //             Arc::new(arrow::array::StringArray::from(vec!["a", "a"])),
    //             Arc::new(Float64Array::from(vec![1.0, 1.0])),
    //             Arc::new(Float64Array::from(vec![2.0, 2.0])),
    //             Arc::new(Int64Array::from(vec![100, 100])),
    //             Arc::new(Float64Array::from(vec![10.0, 20.0])),
    //         ],
    //     )
    //     .unwrap();

    //     match AsyncOdvWriter::classify_batch(profile_batch, &OdvOptions::default()).unwrap() {
    //         OdvBatchType::Profile(_) => (),
    //         _ => panic!("Expected Profile type"),
    //     }

    //     // Test TimeSeries
    //     let timeseries_batch = RecordBatch::try_new(
    //         Arc::new(schema.clone()),
    //         vec![
    //             Arc::new(arrow::array::StringArray::from(vec!["a", "a"])),
    //             Arc::new(Float64Array::from(vec![1.0, 1.0])),
    //             Arc::new(Float64Array::from(vec![2.0, 2.0])),
    //             Arc::new(Int64Array::from(vec![100, 200])),
    //             Arc::new(Float64Array::from(vec![10.0, 10.0])),
    //         ],
    //     )
    //     .unwrap();

    //     match AsyncOdvWriter::classify_batch(timeseries_batch, &OdvOptions::default()).unwrap() {
    //         OdvBatchType::TimeSeries(_) => (),
    //         _ => panic!("Expected TimeSeries type"),
    //     }

    //     // Test Trajectory
    //     let trajectory_batch = RecordBatch::try_new(
    //         Arc::new(schema),
    //         vec![
    //             Arc::new(arrow::array::StringArray::from(vec!["a", "a"])),
    //             Arc::new(Float64Array::from(vec![1.0, 2.0])),
    //             Arc::new(Float64Array::from(vec![2.0, 3.0])),
    //             Arc::new(Int64Array::from(vec![100, 200])),
    //             Arc::new(Float64Array::from(vec![10.0, 10.0])),
    //         ],
    //     )
    //     .unwrap();

    //     match AsyncOdvWriter::classify_batch(trajectory_batch, &OdvOptions::default()).unwrap() {
    //         OdvBatchType::Trajectory(_) => (),
    //         _ => panic!("Expected Trajectory type"),
    //     }
    // }

    // #[test]
    // fn test_has_changes() {
    //     let array = Float64Array::from(vec![1.0, 1.0, 1.0]);
    //     assert!(!AsyncOdvWriter::has_changes(&array));

    //     let array = Float64Array::from(vec![1.0, 2.0, 1.0]);
    //     assert!(AsyncOdvWriter::has_changes(&array));

    //     let array = Float64Array::from(vec![1.0]);
    //     assert!(!AsyncOdvWriter::has_changes(&array));
    // }
}
