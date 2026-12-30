//! The read side of the Icechunk [`Storage`] trait over a registered Beacon object store.

use std::fmt;
use std::ops::Range;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use futures::{Stream, TryStreamExt};
use icechunk_storage::{
    DeleteObjectsResult, ETag, Generation, GetModifiedResult, ListInfo, Storage, StorageContext,
    StorageError, StorageErrorKind, StorageInfo, StorageResult, VersionInfo, VersionedUpdateResult,
};
use object_store::path::Path;
use object_store::{GetOptions, GetRange, ObjectMeta, ObjectStore, ObjectStoreExt};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, StorageError>> + Send>>;

/// The objects of one registered store below a prefix, read only.
#[derive(Clone)]
pub(crate) struct ReadOnlyObjectStorage {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
}

impl ReadOnlyObjectStorage {
    /// The objects of `store` below `prefix`.
    pub(crate) fn new(store: Arc<dyn ObjectStore>, prefix: Path) -> Self {
        Self { store, prefix }
    }

    /// The path in the store of `relative`, a path below the prefix.
    ///
    /// # Errors
    ///
    /// Returns an error when `relative` has an empty, `.` or `..` segment, or a backslash.
    fn object_path(&self, relative: &str) -> StorageResult<Path> {
        // Windows reads a backslash as a separator, so it can leave the prefix.
        if relative.contains('\\') {
            return Err(refused(format!(
                "the object path {relative:?} contains a backslash"
            )));
        }
        let relative = Path::parse(relative).map_err(boxed_error)?;
        let mut path = self.prefix.clone();
        for part in relative.parts() {
            path = path.join(part);
        }
        Ok(path)
    }
}

/// An Icechunk error with the text `message`.
fn refused(message: String) -> StorageError {
    StorageError::capture(StorageErrorKind::ObjectStore(message.into()))
}

/// The error of each operation that is not a read.
fn read_only() -> StorageError {
    refused("Beacon reads virtual chunks only; it does not write or list them".to_string())
}

/// `error` as an Icechunk error.
fn boxed_error<E: std::error::Error + Send + Sync + 'static>(error: E) -> StorageError {
    StorageError::capture(StorageErrorKind::ObjectStore(Box::new(error)))
}

/// `error` as an Icechunk error, with its own kind for an object that is absent.
fn store_error(error: object_store::Error) -> StorageError {
    match error {
        object_store::Error::NotFound { .. } => {
            StorageError::capture(StorageErrorKind::ObjectNotFound)
        }
        other => boxed_error(other),
    }
}

/// The version of an object, for the checksum of a virtual chunk reference.
fn version_info(meta: &ObjectMeta) -> VersionInfo {
    VersionInfo {
        etag: meta.e_tag.clone().map(ETag),
        generation: meta.version.clone().map(Generation),
    }
}

impl fmt::Debug for ReadOnlyObjectStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadOnlyObjectStorage")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for ReadOnlyObjectStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Beacon object store, prefix {:?}", self.prefix.as_ref())
    }
}

// `Storage` needs serde for its type tag. A live store has no serialized form.
impl Serialize for ReadOnlyObjectStorage {
    fn serialize<S: Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(
            "a registered object store cannot be serialized",
        ))
    }
}

impl<'de> Deserialize<'de> for ReadOnlyObjectStorage {
    fn deserialize<D: Deserializer<'de>>(_deserializer: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "a registered object store cannot be deserialized",
        ))
    }
}

impl icechunk_storage::sealed::Sealed for ReadOnlyObjectStorage {}

#[async_trait::async_trait]
#[typetag::serde(name = "beacon_read_only_object_storage")]
impl Storage for ReadOnlyObjectStorage {
    fn storage_info(&self) -> StorageInfo {
        StorageInfo {
            backend_type: "Beacon object store",
            fields: vec![("prefix", self.prefix.to_string())],
        }
    }

    async fn can_write(&self) -> StorageResult<bool> {
        Ok(false)
    }

    async fn get_object_range(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
        range: Option<&Range<u64>>,
    ) -> StorageResult<(ByteStream, VersionInfo)> {
        let path = self.object_path(path)?;
        let options = GetOptions {
            range: range.cloned().map(GetRange::Bounded),
            ..GetOptions::default()
        };
        let result = self
            .store
            .get_opts(&path, options)
            .await
            .map_err(store_error)?;
        let version = version_info(&result.meta);
        Ok((Box::pin(result.into_stream().map_err(store_error)), version))
    }

    async fn put_object(
        &self,
        _ctx: &StorageContext<'_>,
        _path: &str,
        _bytes: Bytes,
        _content_type: Option<&str>,
        _metadata: Vec<(String, String)>,
        _previous_version: Option<&VersionInfo>,
    ) -> StorageResult<VersionedUpdateResult> {
        Err(read_only())
    }

    async fn copy_object(
        &self,
        _ctx: &StorageContext<'_>,
        _from: &str,
        _to: &str,
        _content_type: Option<&str>,
        _version: &VersionInfo,
    ) -> StorageResult<VersionedUpdateResult> {
        Err(read_only())
    }

    async fn list_objects<'a>(
        &'a self,
        _ctx: &StorageContext<'_>,
        _prefix: &str,
    ) -> StorageResult<BoxStream<'a, StorageResult<ListInfo<String>>>> {
        Err(read_only())
    }

    async fn delete_batch(
        &self,
        _ctx: &StorageContext<'_>,
        _prefix: &str,
        _batch: Vec<(String, u64)>,
    ) -> StorageResult<DeleteObjectsResult> {
        Err(read_only())
    }

    async fn get_object_last_modified(
        &self,
        _ctx: &StorageContext<'_>,
        path: &str,
    ) -> StorageResult<DateTime<Utc>> {
        let path = self.object_path(path)?;
        let meta = self.store.head(&path).await.map_err(store_error)?;
        Ok(meta.last_modified)
    }

    async fn get_object_conditional(
        &self,
        _ctx: &StorageContext<'_>,
        _path: &str,
        _previous_version: Option<&VersionInfo>,
    ) -> StorageResult<GetModifiedResult> {
        Err(read_only())
    }
}

#[cfg(test)]
mod tests {
    use object_store::memory::InMemory;

    use super::*;

    #[test]
    fn a_path_stays_below_the_prefix() {
        let storage = ReadOnlyObjectStorage::new(Arc::new(InMemory::new()), Path::from("data/nc"));
        assert_eq!(
            storage.object_path("2024/a.nc").unwrap(),
            Path::from("data/nc/2024/a.nc")
        );
        for path in ["../secret", "a/../../secret", "a//b", "..\\secret"] {
            assert!(storage.object_path(path).is_err(), "{path}");
        }
    }
}
