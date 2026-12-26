//! Copies the comments of `db://<table>/comments.json` to the comments table.
//!
//! Beacon 2.1.0 and earlier keep the comments in these files. The files stay, so an older Beacon
//! can still open the database.

use std::sync::Arc;

use anyhow::Context;
use beacon_local_catalog::comments::TableComments;
use beacon_datafusion_ext::consts::DEFAULT_DB_STORE_URL_OBJECT_URL;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;
use object_store::path::Path;
use object_store::ObjectStoreExt;
use percent_encoding::percent_decode_str;

use super::Migration;
use crate::statement_plan::comments::add_missing_comments;

const COMMENTS_FILE: &str = "comments.json";

/// The format version of the files.
const COMMENTS_VERSION: u64 = 1;

pub(super) struct CommentFilesToTable;

#[async_trait::async_trait]
impl Migration for CommentFilesToTable {
    fn name(&self) -> &'static str {
        "comment_files_to_table"
    }

    async fn run(&self, session: &Arc<SessionContext>) -> anyhow::Result<()> {
        let store = session
            .runtime_env()
            .object_store(DEFAULT_DB_STORE_URL_OBJECT_URL.clone())?;
        let files: Vec<_> = store.list(None).try_collect().await?;

        let mut found = Vec::new();
        for file in files {
            if file.location.filename() != Some(COMMENTS_FILE) {
                continue;
            }
            let bytes = store.get(&file.location).await?.bytes().await?;
            match decode(&file.location, &bytes) {
                Ok(table) => found.push(table),
                Err(error) => {
                    tracing::warn!("Skipped the comments in {}: {error:#}", file.location);
                }
            }
        }
        add_missing_comments(session, &found).await
    }
}

/// The table name and the comments of one file.
fn decode(location: &Path, bytes: &[u8]) -> anyhow::Result<(String, TableComments)> {
    let folder = location
        .as_ref()
        .strip_suffix(COMMENTS_FILE)
        .and_then(|folder| folder.strip_suffix('/'))
        .context("the file is not in a table folder")?;
    // The store percent-encodes a character such as `é` in a table name.
    let table = percent_decode_str(folder).decode_utf8()?.into_owned();

    let mut json: serde_json::Map<String, serde_json::Value> = serde_json::from_slice(bytes)?;
    let version = json.remove("version").and_then(|version| version.as_u64());
    anyhow::ensure!(
        version == Some(COMMENTS_VERSION),
        "the file does not have format version {COMMENTS_VERSION}"
    );
    Ok((table, serde_json::from_value(json.into())?))
}
