//! An object store that refuses to delete one path.

#![allow(dead_code)]

use std::sync::Arc;

use futures::stream::BoxStream;
use futures::StreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as StorePath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

/// An in-memory store. A delete of `refused` fails; each other call passes through.
#[derive(Debug)]
pub struct FailingDeleteStore {
    inner: Arc<InMemory>,
    refused: StorePath,
}

impl FailingDeleteStore {
    pub fn new(refused: &str) -> Self {
        Self {
            inner: Arc::new(InMemory::new()),
            refused: StorePath::from(refused),
        }
    }
}

impl std::fmt::Display for FailingDeleteStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FailingDeleteStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FailingDeleteStore {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StorePath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<StorePath>>,
    ) -> BoxStream<'static, object_store::Result<StorePath>> {
        let inner = Arc::clone(&self.inner);
        let refused = self.refused.clone();
        locations
            .then(move |location| {
                let inner = Arc::clone(&inner);
                let refused = refused.clone();
                async move {
                    let location = location?;
                    if location == refused {
                        return Err(object_store::Error::Generic {
                            store: "FailingDeleteStore",
                            source: "delete refused".into(),
                        });
                    }
                    inner.delete(&location).await?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&StorePath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StorePath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
