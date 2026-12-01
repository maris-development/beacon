//! Gives Lance (object_store 0.14) a Beacon store (object_store 0.13).
//!
//! DataFusion 55 uses object_store 0.13 and Lance 15 uses 0.14. Rust sees the two trait
//! versions as different traits, so [`Store014`] implements the 0.14 trait over a 0.13 store.
//! Each call converts its arguments to 0.13, calls the inner store, and converts the result back.
//! Remove this module when DataFusion and Lance use the same object_store version.

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use object_store as os13;
use object_store_014 as os14;

/// A 0.13 object store behind the 0.14 `ObjectStore` trait.
#[derive(Debug)]
pub struct Store014 {
    inner: Arc<dyn os13::ObjectStore>,
}

impl Store014 {
    /// Wrap `inner`.
    pub fn new(inner: Arc<dyn os13::ObjectStore>) -> Self {
        Self { inner }
    }
}

impl fmt::Display for Store014 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Store014({})", self.inner)
    }
}

#[async_trait]
impl os14::ObjectStore for Store014 {
    async fn put_opts(
        &self,
        location: &os14::path::Path,
        payload: os14::PutPayload,
        opts: os14::PutOptions,
    ) -> os14::Result<os14::PutResult> {
        let result = self
            .inner
            .put_opts(&path_13(location), payload_13(payload), put_options_13(opts))
            .await
            .map_err(error_14)?;
        Ok(put_result_14(result))
    }

    async fn put_multipart_opts(
        &self,
        location: &os14::path::Path,
        opts: os14::PutMultipartOptions,
    ) -> os14::Result<Box<dyn os14::MultipartUpload>> {
        let opts = os13::PutMultipartOptions {
            tags: tags_13(&opts.tags),
            attributes: attributes_13(&opts.attributes),
            extensions: opts.extensions,
        };
        let upload = self
            .inner
            .put_multipart_opts(&path_13(location), opts)
            .await
            .map_err(error_14)?;
        Ok(Box::new(Upload014(upload)))
    }

    async fn get_opts(
        &self,
        location: &os14::path::Path,
        options: os14::GetOptions,
    ) -> os14::Result<os14::GetResult> {
        let result = self
            .inner
            .get_opts(&path_13(location), get_options_13(options))
            .await
            .map_err(error_14)?;
        Ok(get_result_14(result))
    }

    async fn get_ranges(
        &self,
        location: &os14::path::Path,
        ranges: &[Range<u64>],
    ) -> os14::Result<Vec<bytes::Bytes>> {
        self.inner
            .get_ranges(&path_13(location), ranges)
            .await
            .map_err(error_14)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, os14::Result<os14::path::Path>>,
    ) -> BoxStream<'static, os14::Result<os14::path::Path>> {
        let locations = locations
            .map(|location| location.map(|p| path_13(&p)).map_err(error_13))
            .boxed();
        self.inner
            .delete_stream(locations)
            .map(|location| location.map(|p| path_14(&p)).map_err(error_14))
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&os14::path::Path>,
    ) -> BoxStream<'static, os14::Result<os14::ObjectMeta>> {
        let prefix = prefix.map(path_13);
        self.inner
            .list(prefix.as_ref())
            .map_ok(meta_14)
            .map_err(error_14)
            .boxed()
    }

    fn list_with_offset(
        &self,
        prefix: Option<&os14::path::Path>,
        offset: &os14::path::Path,
    ) -> BoxStream<'static, os14::Result<os14::ObjectMeta>> {
        let prefix = prefix.map(path_13);
        self.inner
            .list_with_offset(prefix.as_ref(), &path_13(offset))
            .map_ok(meta_14)
            .map_err(error_14)
            .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&os14::path::Path>,
    ) -> os14::Result<os14::ListResult> {
        let prefix = prefix.map(path_13);
        let result = self
            .inner
            .list_with_delimiter(prefix.as_ref())
            .await
            .map_err(error_14)?;
        Ok(os14::ListResult {
            common_prefixes: result.common_prefixes.iter().map(path_14).collect(),
            objects: result.objects.into_iter().map(meta_14).collect(),
            extensions: Default::default(),
        })
    }

    async fn copy_opts(
        &self,
        from: &os14::path::Path,
        to: &os14::path::Path,
        options: os14::CopyOptions,
    ) -> os14::Result<()> {
        let mode = match options.mode {
            os14::CopyMode::Overwrite => os13::CopyMode::Overwrite,
            os14::CopyMode::Create => os13::CopyMode::Create,
        };
        let options = os13::CopyOptions {
            mode,
            extensions: options.extensions,
        };
        self.inner
            .copy_opts(&path_13(from), &path_13(to), options)
            .await
            .map_err(error_14)
    }

    async fn rename_opts(
        &self,
        from: &os14::path::Path,
        to: &os14::path::Path,
        options: os14::RenameOptions,
    ) -> os14::Result<()> {
        let target_mode = match options.target_mode {
            os14::RenameTargetMode::Overwrite => os13::RenameTargetMode::Overwrite,
            os14::RenameTargetMode::Create => os13::RenameTargetMode::Create,
        };
        let options = os13::RenameOptions {
            target_mode,
            extensions: options.extensions,
        };
        self.inner
            .rename_opts(&path_13(from), &path_13(to), options)
            .await
            .map_err(error_14)
    }
}

/// A 0.13 multipart upload behind the 0.14 `MultipartUpload` trait.
#[derive(Debug)]
struct Upload014(Box<dyn os13::MultipartUpload>);

#[async_trait]
impl os14::MultipartUpload for Upload014 {
    fn put_part(&mut self, data: os14::PutPayload) -> os14::UploadPart {
        let part = self.0.put_part(payload_13(data));
        Box::pin(async move { part.await.map_err(error_14) })
    }

    async fn complete(&mut self) -> os14::Result<os14::PutResult> {
        self.0.complete().await.map(put_result_14).map_err(error_14)
    }

    async fn abort(&mut self) -> os14::Result<()> {
        self.0.abort().await.map_err(error_14)
    }
}

/// The same path in 0.13. It keeps the encoded form, so `b%2Fc` stays one part.
fn path_13(path: &os14::path::Path) -> os13::path::Path {
    // Both versions use the same path rules, so a valid path stays valid.
    os13::path::Path::parse(path.as_ref()).expect("object_store 0.13 accepts a 0.14 path")
}

/// The same path in 0.14. It keeps the encoded form, so `b%2Fc` stays one part.
fn path_14(path: &os13::path::Path) -> os14::path::Path {
    os14::path::Path::parse(path.as_ref()).expect("object_store 0.14 accepts a 0.13 path")
}

fn payload_13(payload: os14::PutPayload) -> os13::PutPayload {
    payload.into_iter().collect()
}

fn tags_13(tags: &os14::TagSet) -> os13::TagSet {
    let mut out = os13::TagSet::default();
    for (key, value) in url::form_urlencoded::parse(tags.encoded().as_bytes()) {
        out.push(&key, &value);
    }
    out
}

fn attributes_13(attributes: &os14::Attributes) -> os13::Attributes {
    attributes
        .iter()
        .filter_map(|(key, value)| {
            let key = match key {
                os14::Attribute::ContentDisposition => os13::Attribute::ContentDisposition,
                os14::Attribute::ContentEncoding => os13::Attribute::ContentEncoding,
                os14::Attribute::ContentLanguage => os13::Attribute::ContentLanguage,
                os14::Attribute::ContentType => os13::Attribute::ContentType,
                os14::Attribute::CacheControl => os13::Attribute::CacheControl,
                os14::Attribute::StorageClass => os13::Attribute::StorageClass,
                os14::Attribute::Metadata(name) => os13::Attribute::Metadata(name.clone()),
                // A newer attribute has no 0.13 form, so the store never sees it.
                _ => return None,
            };
            Some((key, os13::AttributeValue::from(value.as_ref().to_string())))
        })
        .collect()
}

fn attributes_14(attributes: &os13::Attributes) -> os14::Attributes {
    attributes
        .iter()
        .filter_map(|(key, value)| {
            let key = match key {
                os13::Attribute::ContentDisposition => os14::Attribute::ContentDisposition,
                os13::Attribute::ContentEncoding => os14::Attribute::ContentEncoding,
                os13::Attribute::ContentLanguage => os14::Attribute::ContentLanguage,
                os13::Attribute::ContentType => os14::Attribute::ContentType,
                os13::Attribute::CacheControl => os14::Attribute::CacheControl,
                os13::Attribute::StorageClass => os14::Attribute::StorageClass,
                os13::Attribute::Metadata(name) => os14::Attribute::Metadata(name.clone()),
                _ => return None,
            };
            Some((key, os14::AttributeValue::from(value.as_ref().to_string())))
        })
        .collect()
}

fn put_options_13(opts: os14::PutOptions) -> os13::PutOptions {
    let mode = match opts.mode {
        os14::PutMode::Overwrite => os13::PutMode::Overwrite,
        os14::PutMode::Create => os13::PutMode::Create,
        os14::PutMode::Update(version) => os13::PutMode::Update(os13::UpdateVersion {
            e_tag: version.e_tag,
            version: version.version,
        }),
    };
    os13::PutOptions {
        mode,
        tags: tags_13(&opts.tags),
        attributes: attributes_13(&opts.attributes),
        extensions: opts.extensions,
    }
}

fn put_result_14(result: os13::PutResult) -> os14::PutResult {
    os14::PutResult {
        e_tag: result.e_tag,
        version: result.version,
        extensions: Default::default(),
    }
}

fn get_options_13(options: os14::GetOptions) -> os13::GetOptions {
    let range = options.range.map(|range| match range {
        os14::GetRange::Bounded(range) => os13::GetRange::Bounded(range),
        os14::GetRange::Offset(offset) => os13::GetRange::Offset(offset),
        os14::GetRange::Suffix(suffix) => os13::GetRange::Suffix(suffix),
    });
    os13::GetOptions {
        if_match: options.if_match,
        if_none_match: options.if_none_match,
        if_modified_since: options.if_modified_since,
        if_unmodified_since: options.if_unmodified_since,
        range,
        version: options.version,
        head: options.head,
        extensions: options.extensions,
    }
}

fn get_result_14(result: os13::GetResult) -> os14::GetResult {
    let payload = match result.payload {
        os13::GetResultPayload::File(file, path) => os14::GetResultPayload::File(file, path),
        os13::GetResultPayload::Stream(stream) => {
            os14::GetResultPayload::Stream(stream.map_err(error_14).boxed())
        }
    };
    os14::GetResult {
        payload,
        meta: meta_14(result.meta),
        range: result.range,
        attributes: attributes_14(&result.attributes),
        extensions: Default::default(),
    }
}

fn meta_14(meta: os13::ObjectMeta) -> os14::ObjectMeta {
    os14::ObjectMeta {
        location: path_14(&meta.location),
        last_modified: meta.last_modified,
        size: meta.size,
        e_tag: meta.e_tag,
        version: meta.version,
    }
}

/// Map a 0.13 error to the same 0.14 variant.
///
/// Lance commits with conditional writes, so `Precondition`, `AlreadyExists` and `NotFound`
/// must keep their variant.
fn error_14(error: os13::Error) -> os14::Error {
    match error {
        os13::Error::Generic { store, source } => os14::Error::Generic { store, source },
        os13::Error::NotFound { path, source } => os14::Error::NotFound { path, source },
        os13::Error::NotSupported { source } => os14::Error::NotSupported { source },
        os13::Error::AlreadyExists { path, source } => os14::Error::AlreadyExists { path, source },
        os13::Error::Precondition { path, source } => os14::Error::Precondition { path, source },
        os13::Error::NotModified { path, source } => os14::Error::NotModified { path, source },
        os13::Error::NotImplemented {
            operation,
            implementer,
        } => os14::Error::NotImplemented {
            operation,
            implementer,
        },
        os13::Error::PermissionDenied { path, source } => {
            os14::Error::PermissionDenied { path, source }
        }
        os13::Error::Unauthenticated { path, source } => {
            os14::Error::Unauthenticated { path, source }
        }
        os13::Error::UnknownConfigurationKey { store, key } => {
            os14::Error::UnknownConfigurationKey { store, key }
        }
        // InvalidPath and JoinError hold types of the 0.13 crate.
        other => os14::Error::Generic {
            store: "Store014",
            source: Box::new(other),
        },
    }
}

/// Map a 0.14 error to the same 0.13 variant. Only the input of `delete_stream` needs it.
fn error_13(error: os14::Error) -> os13::Error {
    match error {
        os14::Error::Generic { store, source } => os13::Error::Generic { store, source },
        os14::Error::NotFound { path, source } => os13::Error::NotFound { path, source },
        os14::Error::NotSupported { source } => os13::Error::NotSupported { source },
        os14::Error::AlreadyExists { path, source } => os13::Error::AlreadyExists { path, source },
        os14::Error::Precondition { path, source } => os13::Error::Precondition { path, source },
        os14::Error::NotModified { path, source } => os13::Error::NotModified { path, source },
        os14::Error::NotImplemented {
            operation,
            implementer,
        } => os13::Error::NotImplemented {
            operation,
            implementer,
        },
        os14::Error::PermissionDenied { path, source } => {
            os13::Error::PermissionDenied { path, source }
        }
        os14::Error::Unauthenticated { path, source } => {
            os13::Error::Unauthenticated { path, source }
        }
        os14::Error::UnknownConfigurationKey { store, key } => {
            os13::Error::UnknownConfigurationKey { store, key }
        }
        other => os13::Error::Generic {
            store: "Store014",
            source: Box::new(other),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store_014::integration;

    // On Windows, the local store of 0.13 fails some checks of the suite by itself.
    fn store() -> Store014 {
        Store014::new(Arc::new(os13::memory::InMemory::new()))
    }

    #[tokio::test]
    async fn put_get_delete_list() {
        let store = store();
        integration::put_get_delete_list(&store).await;
    }

    #[tokio::test]
    async fn get_opts() {
        let store = store();
        integration::get_opts(&store).await;
    }

    #[tokio::test]
    async fn list_uses_directories_correctly() {
        let store = store();
        integration::list_uses_directories_correctly(&store).await;
    }

    #[tokio::test]
    async fn list_with_delimiter() {
        let store = store();
        integration::list_with_delimiter(&store).await;
    }

    #[tokio::test]
    async fn rename_and_copy() {
        let store = store();
        integration::rename_and_copy(&store).await;
        integration::copy_if_not_exists(&store).await;
        integration::copy_rename_nonexistent_object(&store).await;
    }

    #[tokio::test]
    async fn stream_get() {
        let store = store();
        integration::stream_get(&store).await;
    }

    #[tokio::test]
    async fn conditional_put_keeps_error_variants() {
        let store = Store014::new(Arc::new(os13::memory::InMemory::new()));
        let path = os14::path::Path::from("a/b");
        let create = os14::PutOptions {
            mode: os14::PutMode::Create,
            ..Default::default()
        };
        os14::ObjectStore::put_opts(&store, &path, "x".into(), create.clone())
            .await
            .unwrap();
        let again = os14::ObjectStore::put_opts(&store, &path, "y".into(), create).await;
        assert!(matches!(again, Err(os14::Error::AlreadyExists { .. })));

        let stale = os14::PutOptions {
            mode: os14::PutMode::Update(os14::UpdateVersion {
                e_tag: Some("stale".to_string()),
                version: None,
            }),
            ..Default::default()
        };
        let update = os14::ObjectStore::put_opts(&store, &path, "z".into(), stale).await;
        assert!(matches!(update, Err(os14::Error::Precondition { .. })));

        let missing = os14::path::Path::from("missing");
        let get = os14::ObjectStore::get_opts(&store, &missing, Default::default()).await;
        assert!(matches!(get, Err(os14::Error::NotFound { .. })));
    }
}
