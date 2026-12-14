//! DataFusion sink that writes query results as a flat Zarr v3 store.
//!
//! [`ZarrSink`] writes each column as a 1-D array over the `obs` dimension
//! (see [`crate::writer`]). The sink builds the store in a local scratch
//! directory. Then it uploads the store files to the output path in the object
//! store of [`FileSinkConfig::object_store_url`]. With
//! [`ZarrWriteOptions::zip_output`] set, it uploads one zip file instead.

use std::fmt::Formatter;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::{
    common::exec_datafusion_err,
    datasource::{physical_plan::FileSinkConfig, sink::DataSink},
    execution::{SendableRecordBatchStream, TaskContext},
    physical_plan::{DisplayAs, DisplayFormatType},
};
use futures::StreamExt;
use object_store::buffered::BufWriter;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::io::AsyncWriteExt;

use crate::writer::{ZarrTableWriter, ZarrWriteOptions, archive_store, unsupported_columns};

/// Prefix of the scratch store directory. The runtime sweeps leftovers with
/// this prefix at startup.
const SCRATCH_PREFIX: &str = "beacon_out_";

/// Batches the input side may queue ahead of the writer thread.
const QUEUED_BATCHES: usize = 2;

/// [`DataSink`] that writes batches to a flat zarr store.
#[derive(Debug, Clone)]
pub struct ZarrSink {
    sink_config: FileSinkConfig,
    options: ZarrWriteOptions,
    /// Local directory of the scratch store: the configured tmp store root.
    output_dir: PathBuf,
}

impl ZarrSink {
    pub fn new(
        sink_config: FileSinkConfig,
        options: ZarrWriteOptions,
        output_dir: PathBuf,
    ) -> Self {
        Self {
            sink_config,
            options,
            output_dir,
        }
    }
}

impl DisplayAs for ZarrSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut Formatter) -> std::fmt::Result {
        write!(f, "ZarrSink")
    }
}

#[async_trait::async_trait]
impl DataSink for ZarrSink {
    fn schema(&self) -> &SchemaRef {
        self.sink_config.output_schema()
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        None
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> datafusion::error::Result<u64> {
        let schema = self.sink_config.output_schema().clone();
        let unsupported = unsupported_columns(&schema);
        if !unsupported.is_empty() {
            return Err(exec_datafusion_err!(
                "Zarr output does not support these columns: {}",
                unsupported.join(", ")
            ));
        }

        let store = context
            .runtime_env()
            .object_store(&self.sink_config.object_store_url)?;
        let location = self.sink_config.table_paths[0].prefix().clone();
        if !self.options.zip_output {
            match store.head(&location.clone().join("zarr.json")).await {
                Ok(_) => {
                    return Err(exec_datafusion_err!(
                        "Zarr output target {}{location} already exists",
                        self.sink_config.object_store_url
                    ));
                }
                Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }

        // The scratch directory is removed when this guard drops, also on error.
        let scratch = tempfile::Builder::new()
            .prefix(SCRATCH_PREFIX)
            .suffix(".zarr")
            .tempdir_in(&self.output_dir)
            .map_err(|e| exec_datafusion_err!("create zarr scratch directory: {e}"))?;
        let store_dir = scratch.path().join("store");
        let zip_file = self
            .options
            .zip_output
            .then(|| scratch.path().join("store.zip"));
        let writer_zip_file = zip_file.clone();
        tracing::info!(
            target = %format!("{}{location}", self.sink_config.object_store_url),
            "Writing flat Zarr store"
        );

        // zarrs writes through blocking file I/O and compresses each chunk, so
        // the writer runs on a blocking thread fed through a bounded channel.
        let (sender, mut receiver) = tokio::sync::mpsc::channel::<RecordBatch>(QUEUED_BATCHES);
        let input_failed = Arc::new(AtomicBool::new(false));
        let writer_input_failed = input_failed.clone();
        let chunk_size = self.options.chunk_size;
        let writer_store_dir = store_dir.clone();
        let writer = tokio::task::spawn_blocking(move || -> anyhow::Result<u64> {
            let mut writer = ZarrTableWriter::try_new(&writer_store_dir, schema, chunk_size)?;
            while let Some(batch) = receiver.blocking_recv() {
                writer.write_batch(batch)?;
            }
            // A failed input must not leave a store that looks complete.
            if writer_input_failed.load(Ordering::Acquire) {
                anyhow::bail!("the query input failed");
            }
            let rows = writer.finish()?;
            if let Some(zip_file) = writer_zip_file {
                let file = std::fs::File::create(&zip_file)?;
                archive_store(&writer_store_dir, std::io::BufWriter::new(file))?;
            }
            Ok(rows)
        });

        let mut input = std::pin::pin!(data);
        let mut input_error = None;
        while let Some(batch) = input.next().await {
            match batch {
                Ok(batch) => {
                    // A closed channel means the writer failed; its error follows.
                    if sender.send(batch).await.is_err() {
                        break;
                    }
                }
                Err(error) => {
                    input_failed.store(true, Ordering::Release);
                    input_error = Some(error);
                    break;
                }
            }
        }
        drop(sender);

        let written = writer
            .await
            .map_err(|e| exec_datafusion_err!("zarr writer task failed: {e}"))?;
        if let Some(error) = input_error {
            return Err(error);
        }
        let rows = written.map_err(|e| exec_datafusion_err!("write zarr store: {e:#}"))?;

        match zip_file {
            Some(zip_file) => upload_file(&store, &zip_file, location).await?,
            None => upload_store(&store, store_files(&store_dir)?, &location).await?,
        }
        drop(scratch);
        Ok(rows)
    }
}

/// Uploads the store `files` below `location`.
///
/// The root `zarr.json` goes last, so a reader never sees a root over a partial
/// store. On failure the objects already uploaded are removed.
async fn upload_store(
    store: &Arc<dyn ObjectStore>,
    files: Vec<(PathBuf, Vec<String>)>,
    location: &ObjectPath,
) -> datafusion::error::Result<()> {
    let mut uploaded = Vec::new();
    for (file, parts) in upload_order(files) {
        let mut object = location.clone();
        for part in &parts {
            object = object.join(part.as_str());
        }
        if let Err(error) = upload_file(store, &file, object.clone()).await {
            for done in &uploaded {
                if let Err(cleanup) = store.delete(done).await {
                    tracing::warn!(object = %done, %cleanup, "remove a partial zarr upload");
                }
            }
            return Err(error);
        }
        uploaded.push(object);
    }
    Ok(())
}

/// `files` with the root `zarr.json` moved to the end.
fn upload_order(files: Vec<(PathBuf, Vec<String>)>) -> Vec<(PathBuf, Vec<String>)> {
    let mut ordered = Vec::with_capacity(files.len());
    let mut root = Vec::new();
    for entry in files {
        if entry.1.len() == 1 && entry.1[0] == "zarr.json" {
            root.push(entry);
        } else {
            ordered.push(entry);
        }
    }
    ordered.extend(root);
    ordered
}

/// Every file under `dir`, with the path parts below `dir`.
fn store_files(dir: &Path) -> datafusion::error::Result<Vec<(PathBuf, Vec<String>)>> {
    let mut files = Vec::new();
    let mut pending = vec![(dir.to_path_buf(), Vec::new())];
    while let Some((folder, parts)) = pending.pop() {
        for entry in std::fs::read_dir(&folder)? {
            let entry = entry?;
            let mut child = parts.clone();
            child.push(entry.file_name().to_string_lossy().into_owned());
            if entry.file_type()?.is_dir() {
                pending.push((entry.path(), child));
            } else {
                files.push((entry.path(), child));
            }
        }
    }
    Ok(files)
}

/// Uploads the local `file` to `location` in `store`.
async fn upload_file(
    store: &Arc<dyn ObjectStore>,
    file: &Path,
    location: ObjectPath,
) -> datafusion::error::Result<()> {
    let mut source = tokio::fs::File::open(file).await?;
    let mut writer = BufWriter::new(store.clone(), location);
    tokio::io::copy(&mut source, &mut writer).await?;
    writer.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(parts: &[&str]) -> (PathBuf, Vec<String>) {
        let mut owned = Vec::new();
        for part in parts {
            owned.push(part.to_string());
        }
        (PathBuf::from(parts.join("/")), owned)
    }

    #[test]
    fn root_metadata_uploads_last() {
        let files = vec![
            entry(&["zarr.json"]),
            entry(&["temp", "zarr.json"]),
            entry(&["temp", "c", "0"]),
        ];
        let ordered = upload_order(files);
        assert_eq!(ordered.len(), 3);
        assert_eq!(ordered[2].1, vec!["zarr.json".to_string()]);
    }

    /// A failed upload removes the objects already written.
    #[tokio::test]
    async fn failed_upload_removes_written_objects() {
        let scratch = tempfile::tempdir().unwrap();
        let present = scratch.path().join("present");
        std::fs::write(&present, b"x").unwrap();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let files = vec![
            (present, vec!["temp".to_string(), "zarr.json".to_string()]),
            (
                scratch.path().join("missing"),
                vec!["temp".to_string(), "c".to_string(), "0".to_string()],
            ),
        ];
        let location = ObjectPath::from("out.zarr");

        assert!(upload_store(&store, files, &location).await.is_err());
        let written = store
            .head(&ObjectPath::from("out.zarr/temp/zarr.json"))
            .await;
        assert!(written.is_err(), "the partial upload must be removed");
    }
}
