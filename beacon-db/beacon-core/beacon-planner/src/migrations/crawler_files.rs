//! Copies the crawlers of `db://__crawlers__/<name>.json` to the crawlers table.
//!
//! Beacon 2.1.0 and earlier keep the crawlers in these files. The files stay, so an older Beacon
//! can still open the database.

use std::sync::Arc;

use beacon_local_catalog::crawler::CrawlerDefinition;
use beacon_datafusion_ext::consts::DEFAULT_DB_STORE_URL_OBJECT_URL;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::ObjectStoreExt;

use super::Migration;
use crate::crawler_table::{add_missing_crawlers, ensure_crawlers_table};

const CRAWLERS_FOLDER: &str = "__crawlers__";

pub(super) struct CrawlerFilesToTable;

#[async_trait::async_trait]
impl Migration for CrawlerFilesToTable {
    fn name(&self) -> &'static str {
        "crawler_files_to_table"
    }

    async fn run(&self, session: &Arc<SessionContext>) -> anyhow::Result<()> {
        ensure_crawlers_table(session).await?;
        let store = session
            .runtime_env()
            .object_store(DEFAULT_DB_STORE_URL_OBJECT_URL.clone())?;
        let folder = Path::from(CRAWLERS_FOLDER);
        let files: Vec<_> = store.list(Some(&folder)).try_collect().await?;

        let mut found: Vec<CrawlerDefinition> = Vec::new();
        for file in files {
            if file.location.extension() != Some("json") {
                continue;
            }
            let bytes = store.get(&file.location).await?.bytes().await?;
            match serde_json::from_slice(&bytes) {
                Ok(crawler) => found.push(crawler),
                Err(error) => {
                    tracing::warn!("Skipped the crawler in {}: {error}", file.location);
                }
            }
        }
        add_missing_crawlers(session, &found).await
    }
}
