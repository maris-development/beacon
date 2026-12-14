//! Disk space of the datasets store.

use std::sync::Arc;

use ::axum::{extract::State, Json};

use crate::server::{storage::DatasetStorageInfo, Server};

/// Reports the disk space of the datasets store.
///
/// A local store answers with the space of the disk that holds the datasets
/// directory. An S3 bucket has no capacity, so it answers with the bucket name
/// and the total size of the objects; the free space and the used percent stay
/// `null`. The bucket listing makes this call slow on a large bucket, so poll it
/// at a low rate.
#[tracing::instrument(level = "info", skip(state))]
#[utoipa::path(
    tag = "admin",
    get,
    path = "/api/admin/datasets/storage",
    responses((status = 200, description = "Disk space of the datasets store", body = DatasetStorageInfo)),
    security(("basic-auth" = []), ("bearer" = []))
)]
pub(crate) async fn dataset_storage(State(state): State<Arc<Server>>) -> Json<DatasetStorageInfo> {
    Json(state.dataset_storage().await)
}
